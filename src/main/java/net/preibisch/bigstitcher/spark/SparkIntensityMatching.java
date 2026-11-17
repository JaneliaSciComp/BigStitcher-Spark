package net.preibisch.bigstitcher.spark;

import java.net.URI;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

import mpicbg.spim.data.sequence.ViewId;
import net.imglib2.RealInterval;
import net.preibisch.bigstitcher.spark.abstractcmdline.AbstractSelectableViews;
import net.preibisch.bigstitcher.spark.util.Import;
import net.preibisch.bigstitcher.spark.util.Spark;
import net.preibisch.bigstitcher.spark.util.ViewUtil;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityCorrectionPipeline;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityCorrectionPipeline.Method;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityCorrectionPipeline.Parameters;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityCorrectionPipeline.RegularizationModel;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityCorrectionPipeline.Threshold;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityCorrectionPipeline.TransformationModel;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityThresholds;
import net.preibisch.mvrecon.process.fusion.intensity.ViewPairCoefficientMatches;
import net.preibisch.mvrecon.process.fusion.intensity.ViewPairCoefficientMatchesIO;
import picocli.CommandLine;
import picocli.CommandLine.Option;
import util.URITools;

/**
 * Spark command-line tool that computes pairwise intensity matches between overlapping views, the input
 * for {@link IntensitySolver}. It runs the matching steps of multiview-reconstruction's
 * {@link IntensityCorrectionPipeline} distributed, with the matches on disk: which views overlap is decided on
 * the driver ({@link IntensityCorrectionPipeline#overlappingPairs(List, Map, Map)}: the bounding boxes of the
 * views in world coordinates and then, exactly, their footprints), and every such pair becomes one Spark task
 * ({@link IntensityCorrectionPipeline#matchPair}) that samples both images at {@code --renderScale},
 * splits each view into a grid of {@code --numCoefficients} coefficient regions and matches the intensities
 * of overlapping regions with the chosen {@link IntensityMatchingMethod}. The resulting
 * {@link ViewPairCoefficientMatches} (and the coefficient grid size) are written to {@code --outputPath}
 * with {@link ViewPairCoefficientMatchesIO}, and at the very end the parameters of the matching
 * ({@code matching-done.txt}, {@link IntensityThresholds#writeDone}), from which {@link IntensitySolver} takes the
 * bleach factor and the bleaching rule that belong to the coefficients.
 * <p>
 * Only valid pixels of a view are matched (multiview-reconstruction's {@code ValidPixels}). The image of a sheared
 * (stage-scanned) view is its raw stack padded with zeros: its padding is never sampled, its coefficient regions
 * lie over the raw stack, and it overlaps another view where its footprint does. Every task loads the dataset from
 * its XML and hands it to the library, with the masks of its views.
 * <p>
 * {@code --bleachFactor} matches unbleached intensities: a voxel that n earlier views (same timepoint, lower view
 * setup id) had imaged before is matched as {@code v / (1 - bleachFactor)^n}. Which voxels an earlier view has
 * bleached is counted by the library ({@code Bleaching}): those its footprint covers, or with
 * {@code --maskedBleaching} of those only the ones where the earlier view is valid (its masks count).
 */
public class SparkIntensityMatching extends AbstractSelectableViews
{
	/** How the intensities of two overlapping coefficient regions are matched. */
	public enum IntensityMatchingMethod
	{
		RANSAC, HISTOGRAM
	}

	@Option(names = { "--numCoefficients" }, description = "number of coefficients per dimension (default: 8,8,8)")
	private String numCoefficientsString = "8,8,8";

	@Option(names = { "--renderScale" }, description = "at which scale to sample images (default: 0.25, which meaning using 4x downsampled images)")
	private double renderScale = 0.25;

	@Option(names = { "-o", "--outputPath" }, required = true, description = "path (URI) for saving pairwise intensity matches, e.g., file:/home/fused.n5/intensity/ or e.g. s3://myBucket/data.zarr/intensity/")
	private String outputPathURIString = null;

	@Option(names = { "--minThreshold" }, description = "min threshold for intensities to consider for matching, anything below this value will be discarded (default: 1)")
	private double minIntensityThreshold = 1;

	@Option(names = { "--maxThreshold" }, description = "max threshold for intensities to consider for matching, anything above this value will be discarded (default: none)")
	private double maxIntensityThreshold = Double.NaN;

	@Option(names = { "--minNumCandidates" }, description = "minimum number of (non-discarded) overlapping pixels required to match overlapping coefficient regions (default: 1000)")
	private int minNumCandidates = 1000;

	@Option(names = {"--method"}, defaultValue = "RANSAC", showDefaultValue = CommandLine.Help.Visibility.ALWAYS,
			description = "Method to match intensities between overlapping views: RANSAC or HISTOGRAM")
	private IntensityMatchingMethod intensityMatchingMethod;

	@Option(names = { "--bleachFactor" }, description = "fraction of intensity lost each time a voxel was imaged before: a voxel covered by n earlier views "
			+ "(same timepoint, earlier = lower view setup id) is matched as v / (1 - bleachFactor)^n. The factor is recorded with the matches, stored with the coefficients "
			+ "by solve-intensities and applied by fusion --intensityN5Path (default: 0, no bleaching)")
	private double bleachFactor = 0;

	@Option(names = { "--maskedBleaching" }, description = "only with --bleachFactor: an earlier view has bleached a voxel only where the earlier view is valid, i.e. the masks of the views count "
			+ "(a mask then says where the light went). By default the whole footprint of an earlier view counts as bleached by it (for a sheared view its raw stack, never the padding of its image), "
			+ "whatever its mask says. The rule is recorded with the matches, stored with the coefficients by solve-intensities and used again by fusion --intensityN5Path (default: false)")
	private boolean maskedBleaching = false;

	@CommandLine.Option(names = { "--numIterations" }, description = "number of RANSAC iterations (default: 1000)")
	private int iterations = 1000;

	@CommandLine.Option(names = { "--maxEpsilon" }, description = "maximal allowed transfer error (default: 5.1, only for RANSAC method)")
	private double maxEpsilon = 0.02 * 255;

	@CommandLine.Option(names = { "--minInlierRatio" }, description = "minimal ratio of of inliers to number of candidates (default: 0.1, only for RANSAC method)")
	private double minInlierRatio = 0.1;

	@CommandLine.Option(names = { "--minNumInliers" }, description = "minimally required absolute number of inliers (default: 10, only for RANSAC method)")
	private int minNumInliers = 10;

	@CommandLine.Option(names = { "--maxTrust" }, description = "reject candidates with a cost larger than maxTrust * median cost (default: 3, only for RANSAC method)")
	private double maxTrust = 3.0;

	private SpimData2 dataGlobal;

	private List< ViewId > viewIdsGlobal;

	/**
	 * The options of this command as the parameters of multiview-reconstruction's {@link IntensityCorrectionPipeline}
	 * (the part of them that the matching reads). Both methods fit a plain affine model per pair of coefficient
	 * regions, as this command always did (the regularized model of the pipeline's defaults is the one of
	 * {@link IntensitySolver}).
	 *
	 * @return the parameters of the matching
	 */
	Parameters parameters()
	{
		final Parameters p = new Parameters();

		p.method = intensityMatchingMethod == IntensityMatchingMethod.HISTOGRAM ? Method.HISTOGRAM : Method.RANSAC;
		p.numCoefficients = Import.csvStringToIntArray( numCoefficientsString );
		p.renderScale = renderScale;
		p.threshold = Threshold.FIXED;
		p.minIntensity = minIntensityThreshold;
		p.maxIntensity = maxIntensityThreshold;
		p.minNumCandidates = minNumCandidates;
		p.bleachFactor = bleachFactor;
		p.maskedBleaching = maskedBleaching;
		p.model = TransformationModel.AFFINE;
		p.regularization1 = RegularizationModel.NONE;
		p.regularization2 = RegularizationModel.NONE;
		p.ransacIterations = iterations;
		p.maxEpsilon = maxEpsilon;
		p.minInlierRatio = minInlierRatio;
		p.minNumInliers = minNumInliers;
		p.maxTrust = maxTrust;

		return p;
	}

	@Override
	public Void call() throws Exception
	{
		this.setRegion();

		// fails on the driver (e.g. a bleach factor of 1), not in every Spark task
		final Parameters p = parameters();
		p.validate();

		this.dataGlobal = this.loadSpimData2();

		if ( dataGlobal == null )
			throw new IllegalArgumentException( "Couldn't load SpimData XMl project." );

		this.viewIdsGlobal = serializable( loadViewIds( dataGlobal ) );

		if ( viewIdsGlobal == null || viewIdsGlobal.isEmpty() )
			throw new IllegalArgumentException( "No ViewIds found." );

		// views with masks: the data of their stored masks has to be there (every task looks for it next to the XML)
		final String missingMasks = ViewUtil.missingMaskData( dataGlobal, viewIdsGlobal );

		if ( missingMasks != null )
			throw new IllegalArgumentException( missingMasks );

		if ( maskedBleaching && !( bleachFactor > 0 ) )
			System.out.println( "--maskedBleaching says which voxels earlier views have bleached; without a --bleachFactor nothing is unbleached and it has no effect." );

		// Global variables that need to be serialized for Spark as each job needs access to them
		final URI xmlURI = this.xmlURI;
		final URI outputURI = URITools.toURI( outputPathURIString );

		System.out.println( "Intensity matching: " + p );

		new ViewPairCoefficientMatchesIO( outputURI ).writeCoefficientsSize( p.numCoefficients );

		System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): computing bounds ... " );

		// on the driver: doing this with Spark is too slow, since it requires to load the XML many times, which takes long for 415 ViewSetups.
		// The bounds of a view are those of its footprint (for a sheared view its raw stack as it lies in the world, not its padded image)
		final Map< ViewId, RealInterval > viewBounds = IntensityCorrectionPipeline.bounds( dataGlobal, viewIdsGlobal );
		final Map< ViewId, double[][] > viewFootprints = IntensityCorrectionPipeline.footprints( dataGlobal, viewIdsGlobal );

		System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): computing view ids to match ... " );

		// the pairs whose bounds intersect and whose footprints do (exactly): rotated, affine-registered and sheared views can
		// have bounding boxes that intersect while the views do not
		final List< ViewId[] > viewIdPairsToMatch = IntensityCorrectionPipeline.overlappingPairs( viewIdsGlobal, viewBounds, viewFootprints );

		System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): " + viewIdPairsToMatch.size() + " overlapping pairs of " + viewIdsGlobal.size() + " views." );

		// per view the earlier views (same timepoint, lower view setup id) that overlap it; empty without a bleach factor
		final Map< ViewId, List< ViewId > > bleachers = IntensityCorrectionPipeline.bleachers( viewIdsGlobal, viewBounds, viewFootprints, p.bleachFactor );

		if ( p.bleachFactor > 0 )
			System.out.println( "Unbleaching with factor " + p.bleachFactor + " (" + ( p.maskedBleaching ? "an earlier view has bleached where it is valid: masks count" : "an earlier view has bleached where its footprint is" ) +
					"); views with earlier overlapping views: " + bleachers.values().stream().filter( b -> !b.isEmpty() ).count() );

		if ( viewIdPairsToMatch.isEmpty() )
		{
			// nothing to distribute (an RDD cannot have 0 partitions): no Spark context is started
			System.out.println( "None of the " + viewIdsGlobal.size() + " selected views overlap, there is nothing to match. No matches were written to " + outputURI + "." );

			IntensityThresholds.writeDone( outputURI, p.toString() );

			System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): Done.");

			return null;
		}

		final SparkConf conf = new SparkConf().setAppName("SparkIntensityMatching");

		if ( localSparkBindAddress )
		{
			conf.set("spark.driver.bindAddress", "127.0.0.1");
			conf.set("spark.driver.host", "localhost");
			org.apache.spark.util.Utils.setCustomHostname("localhost");
		}

		final JavaSparkContext sc = new JavaSparkContext(conf);

		try
		{
			sc.setLogLevel("ERROR");

			System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): running ... " );

			final JavaRDD< ViewId[] > viewPairRDD = sc.parallelize( viewIdPairsToMatch, Math.min( Spark.maxPartitions, viewIdPairsToMatch.size() ) );
			viewPairRDD.foreach( views -> {
				final SpimData2 dataLocal = Spark.getSparkJobSpimData2( xmlURI );
				System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): " + views[ 0 ].getViewSetupId() + "<>" + views[ 1 ].getViewSetupId() );

				// a fixed threshold (no per-view thresholds); only valid pixels of both views are matched
				final ViewPairCoefficientMatches matches = IntensityCorrectionPipeline.matchPair( dataLocal, views[ 0 ], views[ 1 ], null, bleachers, p );

				final ViewPairCoefficientMatchesIO matchWriter = new ViewPairCoefficientMatchesIO(outputURI);
				matchWriter.write( matches );
			} );
		}
		finally
		{
			sc.close();
		}

		// only now: what the matches were computed with (solve-intensities stores the bleach factor and the bleaching rule
		// with the coefficients); a run that failed leaves no record
		IntensityThresholds.writeDone( outputURI, p.toString() );

		System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): Done.");

		return null;
	}

	static List< ViewId > serializable( final List< ? extends ViewId > list )
	{
		return list
				.stream()
				.map( v -> new ViewId( v.getTimePointId(), v.getViewSetupId() ) )
				.collect( Collectors.toList() );
	}

	public static void main(final String... args)
	{
		System.out.println(Arrays.toString(args));
		System.exit(new CommandLine(new SparkIntensityMatching()).execute(args));
	}

}

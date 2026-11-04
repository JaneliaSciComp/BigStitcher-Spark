package net.preibisch.bigstitcher.spark;

import static net.imglib2.util.Intervals.intersect;
import static net.imglib2.util.Intervals.isEmpty;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

import mpicbg.models.AffineModel1D;
import mpicbg.models.IdentityModel;
import mpicbg.models.InterpolatedAffineModel1D;
import mpicbg.models.Model;
import mpicbg.models.TranslationModel1D;
import mpicbg.spim.data.SpimDataException;
import mpicbg.spim.data.sequence.ViewId;
import net.preibisch.mvrecon.process.fusion.intensity.mpicbg.ScaleModel1D;
import net.imglib2.RandomAccessibleInterval;
import net.imglib2.RealInterval;
import net.imglib2.util.Pair;
import net.imglib2.util.Cast;
import net.preibisch.bigstitcher.spark.abstractcmdline.AbstractSelectableViews;
import net.preibisch.mvrecon.process.fusion.intensity.AutoThreshold;
import net.preibisch.bigstitcher.spark.util.Import;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityThresholds;
import net.preibisch.bigstitcher.spark.util.Spark;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityCorrection;
import net.preibisch.mvrecon.process.interestpointregistration.pairwise.constellation.grouping.Group;
import net.preibisch.mvrecon.process.fusion.intensity.ViewPairCoefficientMatches;
import net.preibisch.mvrecon.process.fusion.intensity.ViewPairCoefficientMatchesIO;
import picocli.CommandLine;
import picocli.CommandLine.Option;
import scala.Tuple2;
import util.URITools;

/**
 * Spark command-line tool that computes pairwise intensity matches between overlapping views, the input
 * for {@link IntensitySolver}. The bounds of all selected views are computed on the driver, and every pair
 * of views whose bounds intersect becomes one Spark task that samples both images at {@code --renderScale},
 * splits each view into a grid of {@code --numCoefficients} coefficient regions and matches the intensities
 * of overlapping regions with the chosen {@link IntensityMatchingMethod}. The resulting
 * {@link ViewPairCoefficientMatches} (and the coefficient grid size) are written to {@code --outputPath}
 * with {@link ViewPairCoefficientMatchesIO}.
 */
public class SparkIntensityMatching extends AbstractSelectableViews
{
	/** How the intensities of two overlapping coefficient regions are matched. */
	public enum IntensityMatchingMethod
	{
		RANSAC, HISTOGRAM
	}

	public enum TransformationModel
	{
		AFFINE, TRANSLATION, SCALE, IDENTITY
	}

	public enum RegularizationModel
	{
		NONE, AFFINE, TRANSLATION, SCALE, IDENTITY
	}

	@Option(names = { "--numCoefficients" }, description = "number of coefficients per dimension (default: 8,8,8)")
	private String numCoefficientsString = "8,8,8";

	@Option(names = { "--renderScale" }, description = "at which scale to sample images (default: 0.25, which meaning using 4x downsampled images)")
	private double renderScale = 0.25;

	@Option(names = { "-o", "--outputPath" }, required = true, description = "path (URI) for saving pairwise intensity matches, e.g., file:/home/fused.n5/intensity/ or e.g. s3://myBucket/data.zarr/intensity/")
	private String outputPathURIString = null;

	@Option(names = { "--minThreshold" }, description = "min threshold for intensities to consider for matching, anything below this value will be discarded; either a fixed value, or LI or OTSU to compute it per view (at --renderScale) and use max(thresholdView1, thresholdView2) for each pair (default: 1)")
	private String minThresholdString = "1";

	@Option(names = { "--maxThreshold" }, description = "max threshold for intensities to consider for matching, anything above this value will be discarded (default: none)")
	private double maxIntensityThreshold = Double.NaN;

	@Option(names = { "--minNumCandidates" }, description = "minimum number of (non-discarded) overlapping pixels required to match overlapping coefficient regions (default: 1000)")
	private int minNumCandidates = 1000;

	@Option(names = {"--method"}, defaultValue = "RANSAC", showDefaultValue = CommandLine.Help.Visibility.ALWAYS,
			description = "Method to match intensities between overlapping views: RANSAC or HISTOGRAM")
	private IntensityMatchingMethod intensityMatchingMethod;

	@Option(names = { "--numBins" }, description = "number of quantile samples (bins) taken from each intensity distribution for histogram matching (default: 100, only for HISTOGRAM method)")
	private int numBins = 100;

	@Option(names = { "-tm", "--transformationModel" }, description = "which 1D transformation model to use for intensity matching; AFFINE, TRANSLATION, SCALE or IDENTITY (default: AFFINE)")
	private TransformationModel transformationModel = TransformationModel.AFFINE;

	@Option(names = { "-rm1", "--regularizationModel1" }, description = "first regularization model for the transformation model; NONE, AFFINE, TRANSLATION, SCALE or IDENTITY (default: TRANSLATION)")
	private RegularizationModel regularizationModel1 = RegularizationModel.TRANSLATION;

	@Option(names = { "--lambda1" }, description = "lambda [0..1] for the first regularization model (default: 0.01)")
	private double lambda1 = 0.01;

	@Option(names = { "-rm2", "--regularizationModel2" }, description = "second regularization model for the transformation model; NONE, AFFINE, TRANSLATION, SCALE or IDENTITY (default: IDENTITY)")
	private RegularizationModel regularizationModel2 = RegularizationModel.IDENTITY;

	@Option(names = { "--lambda2" }, description = "lambda [0..1] for the second regularization model (default: 0.01)")
	private double lambda2 = 0.01;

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

	@Override
	public Void call() throws Exception
	{
		this.setRegion();

		if ( numBins < 2 )
			throw new IllegalArgumentException( "--numBins must be >= 2 (a single sample only ever matches each distribution's minimum), but was " + numBins );

		final AutoThreshold.Method autoThresholdMethod = parseAutoThresholdMethod( minThresholdString );
		final double fixedMinIntensityThreshold = autoThresholdMethod == null ? Double.parseDouble( minThresholdString ) : Double.NaN;

		// build the model once here so an invalid lambda fails on the driver, not in every Spark task
		createModelInstance( transformationModel, regularizationModel1, lambda1, regularizationModel2, lambda2 );

		this.dataGlobal = this.loadSpimData2();

		if ( dataGlobal == null )
			throw new IllegalArgumentException( "Couldn't load SpimData XMl project." );

		this.viewIdsGlobal = serializable( loadViewIds( dataGlobal ) );

		if ( viewIdsGlobal == null || viewIdsGlobal.isEmpty() )
			throw new IllegalArgumentException( "No ViewIds found." );


		// Global variables that need to be serialized for Spark as each job needs access to them
		final URI xmlURI = this.xmlURI;
		final double renderScale = this.renderScale;
		final int[] coefficientsSize = Import.csvStringToIntArray( numCoefficientsString );
		final URI outputURI = URITools.toURI( outputPathURIString );
		final double maxIntensityThreshold = this.maxIntensityThreshold;
		final long downsampling = Math.max( 1, Math.round( 1.0 / renderScale ) );
		final int minNumCandidates = this.minNumCandidates;
		final int iterations = this.iterations;
		final double maxEpsilon = this.maxEpsilon;
		final double minInlierRatio = this.minInlierRatio;
		final int minNumInliers = this.minNumInliers;
		final double maxTrust = this.maxTrust;
		final IntensityMatchingMethod method = this.intensityMatchingMethod;
		final int numBins = this.numBins;
		final TransformationModel transformationModel = this.transformationModel;
		final RegularizationModel regularizationModel1 = this.regularizationModel1;
		final double lambda1 = this.lambda1;
		final RegularizationModel regularizationModel2 = this.regularizationModel2;
		final double lambda2 = this.lambda2;

		System.out.println( "Intensity matching model: " + transformationModel
				+ ", regularized by " + regularizationModel1 + " (lambda1=" + lambda1 + ")"
				+ " and " + regularizationModel2 + " (lambda2=" + lambda2 + ")" );

		new ViewPairCoefficientMatchesIO( outputURI ).writeCoefficientsSize( coefficientsSize );

		final SparkConf conf = new SparkConf().setAppName("SparkIntensityMatching");

		if ( localSparkBindAddress )
		{
			conf.set("spark.driver.bindAddress", "127.0.0.1");
			conf.set("spark.driver.host", "localhost");
			org.apache.spark.util.Utils.setCustomHostname("localhost");
		}

		final JavaSparkContext sc = new JavaSparkContext(conf);
		sc.setLogLevel("ERROR");

		System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): computing bounds ... " );

		// doing this with Spark is too slow, since it requires to load the XML many times, which takes long for 415 ViewSetups
		/*
		final JavaRDD< ViewId > viewIdRDD = sc.parallelize( viewIdsGlobal, Math.min( Spark.maxPartitions, viewIdsGlobal.size() ) );
		final JavaPairRDD< ViewId, RealInterval > viewBoundsRDD = viewIdRDD.mapToPair( viewId -> {
			final SpimData2 dataLocal = Spark.getSparkJobSpimData2( xmlURI );
			final RealInterval bounds = IntensityCorrection.getBounds( dataLocal, viewId );
			return new Tuple2<>( viewId, IntensityCorrection.SerializableRealInterval.serializable( bounds ) );
		} );
		final Map< ViewId, RealInterval > viewBounds = viewBoundsRDD.collectAsMap();
		*/

		final Map< ViewId, RealInterval > viewBounds = new HashMap<ViewId, RealInterval>();

		viewIdsGlobal.forEach( viewId -> {
			final RealInterval bounds = IntensityCorrection.getBounds( dataGlobal, viewId );
			viewBounds.put(viewId, IntensityCorrection.SerializableRealInterval.serializable( bounds ) );
		} );

		System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): computing view ids to match ... " );

		final List< Tuple2< ViewId, ViewId > > viewIdPairsToMatch = new ArrayList<>();
		final int numViewIds = viewIdsGlobal.size();
		for ( int i = 0; i < numViewIds; i++ )
		{
			final ViewId view0 = viewIdsGlobal.get( i );
			final RealInterval bounds0 = viewBounds.get( view0 );
			for ( int j = i + 1; j < numViewIds; j++ )
			{
				final ViewId view1 = viewIdsGlobal.get( j );
				final RealInterval bounds1 = viewBounds.get( view1 );
				if ( !isEmpty( intersect( bounds0, bounds1 ) ) )
				{
					viewIdPairsToMatch.add( new Tuple2<>( view0, view1 ) );
				}
			}
		}

		// one threshold per view, from the whole view at --renderScale, like the reference
		// Python pipeline's per-tile Li/Otsu; each pair is then gated at the higher of the two
		final Map< ViewId, Double > viewThresholds;

		if ( autoThresholdMethod == null )
		{
			viewThresholds = null;
		}
		else
		{
			final List< ViewId > viewsToThreshold = viewIdPairsToMatch.stream()
					.flatMap( pair -> Stream.of( pair._1(), pair._2() ) )
					.distinct()
					.collect( Collectors.toList() );

			System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): computing " + autoThresholdMethod
					+ " threshold for " + viewsToThreshold.size() + " views (at most " + downsampling + "x downsampling) ... " );

			final JavaRDD< ViewId > viewRDD = sc.parallelize( viewsToThreshold, Math.min( Spark.maxPartitions, viewsToThreshold.size() ) );

			// threshold and background level from the same image, so the background costs no extra read
			final Map< ViewId, double[] > levels = new HashMap<>( viewRDD.mapToPair( viewId -> {
				final SpimData2 dataLocal = Spark.getSparkJobSpimData2( xmlURI );
				final Pair< RandomAccessibleInterval< ? >, Long > img = AutoThreshold.openForHistogram(
						dataLocal.getSequenceDescription().getImgLoader(), viewId, downsampling );
				System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): " + Group.pvid( viewId )
						+ " threshold from stored level at " + img.getB() + "x downsampling" );
				return new Tuple2<>( viewId, new double[] {
						AutoThreshold.compute( autoThresholdMethod, Cast.unchecked( img.getA() ) ),
						IntensityThresholds.percentile( Cast.unchecked( img.getA() ), IntensityThresholds.BACKGROUND_PERCENTILE ) } );
			} ).collectAsMap() );

			viewThresholds = new HashMap<>();
			final Map< ViewId, Double > viewBackgrounds = new HashMap<>();
			levels.forEach( ( viewId, l ) -> {
				viewThresholds.put( viewId, l[ 0 ] );
				viewBackgrounds.put( viewId, l[ 1 ] );
			} );
			IntensityThresholds.writeBackgrounds( outputURI, viewBackgrounds );

			// a constant view cannot be split; fall back to the default floor of 1 so it is
			// not silently matched against its full background
			viewThresholds.replaceAll( ( viewId, threshold ) -> {
				if ( !Double.isNaN( threshold ) )
					return threshold;
				System.out.println( "WARNING: view " + Group.pvid( viewId ) + " has a constant image at this scale, "
						+ autoThresholdMethod + " threshold undefined, using 1 instead." );
				return 1.0;
			} );

			printThresholdSummary( viewThresholds );
			IntensityThresholds.write( outputURI, viewThresholds );
		}

		System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): running ... " );

		final JavaRDD< Tuple2< ViewId, ViewId > > viewPairRDD = sc.parallelize( viewIdPairsToMatch, Math.min( Spark.maxPartitions, viewIdPairsToMatch.size() ) );
		viewPairRDD.foreach( views -> {
			final SpimData2 dataLocal = Spark.getSparkJobSpimData2( xmlURI );
			System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): " + views._1().getViewSetupId() + "<>" + views._2().getViewSetupId() );

			final Model< ? > model = createModelInstance( transformationModel, regularizationModel1, lambda1, regularizationModel2, lambda2 );

			// the shared floor: a pair is compared only where BOTH views are foreground
			final double minIntensityThreshold = viewThresholds == null
					? fixedMinIntensityThreshold
					: Math.max( viewThresholds.get( views._1() ), viewThresholds.get( views._2() ) );

			final ViewPairCoefficientMatches matches;
			if ( method == IntensityMatchingMethod.RANSAC )
			{
				matches = IntensityCorrection.matchRansac( dataLocal, views._1(), views._2(), renderScale, coefficientsSize,
						minIntensityThreshold, maxIntensityThreshold, minNumCandidates, model, iterations, maxEpsilon, minInlierRatio, minNumInliers, maxTrust );
			}
			else // method == IntensityMatchingMethod.HISTOGRAM
			{
				matches = IntensityCorrection.matchHistograms( dataLocal, views._1(), views._2(), renderScale, coefficientsSize,
						minIntensityThreshold, maxIntensityThreshold, minNumCandidates, model, numBins );
			}
			final ViewPairCoefficientMatchesIO matchWriter = new ViewPairCoefficientMatchesIO(outputURI);
			matchWriter.write( matches );
		} );

		// only now: a crashed job must NOT leave a directory that looks complete
		IntensityThresholds.writeDone( outputURI, "minThreshold=" + minThresholdString + " maxThreshold=" + maxIntensityThreshold
				+ " numCoefficients=" + numCoefficientsString + " renderScale=" + renderScale + " method=" + method
				+ " model=" + transformModelSummary( transformationModel, regularizationModel1, lambda1, regularizationModel2, lambda2 ) );

		sc.close();

		System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): Done.");

		return null;
	}

	/**
	 * @return the auto-threshold method named by {@code --minThreshold}, or null if it is a fixed value
	 */
	static AutoThreshold.Method parseAutoThresholdMethod( final String minThreshold )
	{
		final String s = minThreshold.trim();

		for ( final AutoThreshold.Method method : AutoThreshold.Method.values() )
			if ( method.name().equalsIgnoreCase( s ) )
				return method;

		try
		{
			Double.parseDouble( s );
			return null;
		}
		catch ( final NumberFormatException e )
		{
			throw new IllegalArgumentException( "--minThreshold must be a number, LI or OTSU, but was '" + minThreshold + "'" );
		}
	}

	private static void printThresholdSummary( final Map< ViewId, Double > viewThresholds )
	{
		final double[] sorted = viewThresholds.values().stream().mapToDouble( Double::doubleValue ).sorted().toArray();

		System.out.println( String.format( "Per-view thresholds: min %.2f, median %.2f, max %.2f",
				sorted[ 0 ], sorted[ sorted.length / 2 ], sorted[ sorted.length - 1 ] ) );
	}

	@SuppressWarnings({ "rawtypes", "unchecked" })
	public static Model< ? > createModelInstance(
			final TransformationModel transformationModel,
			final RegularizationModel regularizationModel1,
			final double lambda1,
			final RegularizationModel regularizationModel2,
			final double lambda2 )
	{
		Model< ? > model = createBaseModel( transformationModel );

		if ( regularizationModel1 != RegularizationModel.NONE )
			model = new InterpolatedAffineModel1D( model, createRegularizationModel( regularizationModel1 ), checkLambda( "--lambda1", lambda1 ) );

		if ( regularizationModel2 != RegularizationModel.NONE )
			model = new InterpolatedAffineModel1D( model, createRegularizationModel( regularizationModel2 ), checkLambda( "--lambda2", lambda2 ) );

		return model;
	}

	static String transformModelSummary( final TransformationModel tm, final RegularizationModel rm1, final double lambda1,
			final RegularizationModel rm2, final double lambda2 )
	{
		return tm + "+" + rm1 + "(" + lambda1 + ")+" + rm2 + "(" + lambda2 + ")";
	}

	static double checkLambda( final String name, final double lambda )
	{
		// the negated form also rejects NaN
		if ( !( lambda >= 0.0 && lambda <= 1.0 ) )
			throw new IllegalArgumentException( name + " must be in [0..1], but was " + lambda );

		return lambda;
	}

	private static Model< ? > createBaseModel( final TransformationModel transformationModel )
	{
		if ( transformationModel == TransformationModel.TRANSLATION )
			return new TranslationModel1D();
		else if ( transformationModel == TransformationModel.SCALE )
			return new ScaleModel1D();
		else if ( transformationModel == TransformationModel.IDENTITY )
			return new IdentityModel();
		else
			return new AffineModel1D();
	}

	private static Model< ? > createRegularizationModel( final RegularizationModel regularizationModel )
	{
		if ( regularizationModel == RegularizationModel.TRANSLATION )
			return new TranslationModel1D();
		else if ( regularizationModel == RegularizationModel.SCALE )
			return new ScaleModel1D();
		else if ( regularizationModel == RegularizationModel.IDENTITY )
			return new IdentityModel();
		else
			return new AffineModel1D();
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

package net.preibisch.bigstitcher.spark;

import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.janelia.saalfeldlab.n5.N5Writer;
import org.janelia.saalfeldlab.n5.universe.StorageFormat;
import org.slf4j.LoggerFactory;

import mpicbg.spim.data.sequence.ViewId;
import net.preibisch.bigstitcher.spark.abstractcmdline.AbstractSelectableViews;
import net.preibisch.bigstitcher.spark.util.Import;
import net.preibisch.bigstitcher.spark.util.N5Util;
import net.preibisch.bigstitcher.spark.util.ViewUtil;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.process.fusion.intensity.Coefficients;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityCorrection;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityCorrectionPipeline;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityCorrectionPipeline.Parameters;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityThresholds;
import net.preibisch.mvrecon.process.fusion.intensity.ViewPairCoefficientMatches;
import net.preibisch.mvrecon.process.fusion.intensity.ViewPairCoefficientMatchesIO;
import picocli.CommandLine;
import util.URITools;

/**
 * Command-line tool that solves globally for per-view intensity correction coefficients. It reads the
 * pairwise {@link ViewPairCoefficientMatches} written by {@link SparkIntensityMatching} for all pairs of
 * the selected views, runs the solve of multiview-reconstruction's {@link IntensityCorrectionPipeline}
 * ({@link IntensityCorrectionPipeline#solve}) for at most {@code --maxIterations}
 * iterations and writes the resulting per-view {@link Coefficients} into an N5/Zarr/HDF5 container, one
 * dataset per view at {@code <group>/setup<s>/timepoint<t>/<dataset>}. The storage format is guessed
 * from the extension of the output path unless given with {@code -s}; a mismatch between the coefficient
 * grid size stored with the matches and {@code --numCoefficients} is reported on stderr but is not fatal.
 * <p>
 * If the matches were unbleached ({@code match-intensities --bleachFactor}), the bleach factor and the rule by
 * which earlier views were counted ({@code --maskedBleaching}) are taken from the record of the matching
 * ({@code matching-done.txt}) and stored with the coefficients of every view, as multiview-reconstruction stores
 * them ({@link Coefficients#bleachFactor()}, {@link Coefficients#maskedBleaching()}): the fusion counts again
 * with them. Sheared (stage-scanned) views need nothing here: their coefficient grid lies over the raw stack,
 * which the matching and the fusion know.
 */
public class IntensitySolver extends AbstractSelectableViews {

	@CommandLine.Option(names = { "--numCoefficients" }, description = "number of coefficients per dimension (default: 8,8,8)")
	private String numCoefficientsString = "8,8,8";

	@CommandLine.Option(names = { "--matchesPath" }, required = true, description = "path (URI) for loading pairwise intensity matches, e.g., file:/home/fused.n5/intensity/ or e.g. s3://myBucket/data.zarr/intensity/")
	private String matchesPathURIString = null;

	@CommandLine.Option(names = { "--maxIterations" }, description = "max number of iterations for solve (default: 1000)")
	private Integer maxIterations = 1000;

	@CommandLine.Option(names = { "-o", "--intensityN5Path" }, required = true, description = "N5/ZARR/HDF5 base path for saving coefficients (e.g. s3://myBucket/coefficients.n5)")
	private String outputPathURIString = null;

	@CommandLine.Option(names = {"-s", "--intensityN5Storage"}, description = "output storage type, can be used to override guessed format (default: guess from n5Path file/directory-ending)")
	private StorageFormat storageType = null;

	@CommandLine.Option(names = { "--intensityN5Group" }, description = "group under which coefficient datasets are stored (default: \"\")")
	private String outputGroup = "";

	@CommandLine.Option(names = { "--intensityN5Dataset" }, description = "dataset name for each coefficient dataset (default: \"intensity\"). The coefficients for view(s,t) are stored in dataset \"{-n5Group}/setup{s}/timepoint{t}/{n5Dataset}\"")
	private String outputDataset = "intensity";

	@Override
	public Void call() throws Exception
	{
		this.setRegion();

		final URI outPathURI = URITools.toURI( outputPathURIString );
		System.out.println( "Writing coefficients to: " + outPathURI );

		if ( storageType == null )
		{
			if ( outputPathURIString.toLowerCase().endsWith( ".zarr" ) )
				storageType = StorageFormat.ZARR;
			else if ( outputPathURIString.toLowerCase().endsWith( ".n5" ) )
				storageType = StorageFormat.N5;
			else if ( outputPathURIString.toLowerCase().endsWith( ".h5" ) || outPathURI.toString().toLowerCase().endsWith( ".hdf5" ) )
				storageType = StorageFormat.HDF5;
			else
			{
				System.out.println( "Unable to guess format from URI '" + outPathURI + "', please specify using '-s'");
				return null;
			}

			System.out.println( "Guessed format " + storageType + " will be used to open URI '" + outPathURI + "', you can override it using '-s'");
		}
		else
		{
			System.out.println( "Format " + storageType + " will be used to open " + outPathURI );
		}

		final SpimData2 spimData = this.loadSpimData2();
		if ( spimData == null )
			throw new IllegalArgumentException( "Couldn't load SpimData XMl project." );

		final List< ViewId > views = loadViewIds( spimData );
		if ( views == null || views.isEmpty() )
			throw new IllegalArgumentException( "No ViewIds found." );

		final N5Writer n5Writer = N5Util.createN5Writer( outPathURI, storageType );

		final int[] coefficientsSize = Import.csvStringToIntArray( numCoefficientsString );
		final URI matchesURI = URITools.toURI( matchesPathURIString );

		// what the matches were computed with (written by match-intensities when it is done): the bleach factor and the
		// bleaching rule belong to the coefficients, fusion counts the earlier views again with them
		final Parameters p = parameters( coefficientsSize, IntensityThresholds.readDone( matchesURI ) );

		final ViewPairCoefficientMatchesIO matchesIO = new ViewPairCoefficientMatchesIO( matchesURI );
		final int[] matchesCoefficientsSize = matchesIO.readCoefficientsSize();
		if ( !Arrays.equals( matchesCoefficientsSize, coefficientsSize ) )
		{
			System.err.println( "numCoefficients stored with matches is different from specified numCoefficients argument!" );
		}

		final List< ViewPairCoefficientMatches > pairwiseMatches = new ArrayList<>();
		for ( int i = 0; i < views.size(); ++i )
		{
			ViewUtil.progressPercentage(i, views.size());

			for ( int j = i + 1; j < views.size(); ++j )
			{
				final ViewPairCoefficientMatches matches = matchesIO.read( views.get( i ), views.get( j ) );
				if ( matches != null )
					pairwiseMatches.add( matches );
			}
		}

		System.out.println( "\nConnected pairs: " + pairwiseMatches.size() );
		System.out.println( "Running solve... " );

		// a fixed threshold (no per-view thresholds, no background levels)
		final Map< ViewId, Coefficients > coefficients = IntensityCorrectionPipeline.solve( pairwiseMatches, null, null, p );

		IntensityCorrection.writeCoefficients( n5Writer, outputGroup, outputDataset, coefficients );

		System.out.println( "Done.");

		return null;
	}

	/**
	 * The options of this command and the record of the matching as the parameters of multiview-reconstruction's
	 * {@link IntensityCorrectionPipeline} (the part of them that the solve reads): the regularized affine model of
	 * the pipeline's defaults, which this command always solved with, and the bleach factor and bleaching rule of
	 * the matching, which the solve stores with the coefficients.
	 *
	 * @param coefficientsSize the number of coefficient regions per dimension
	 * @param matchingDone the record of the matching ({@code IntensityThresholds.readDone}), {@code null} if the
	 *            matches have none: they were written before match-intensities recorded its parameters (and then
	 *            without a bleach factor), or match-intensities did not finish
	 * @return the parameters of the solve
	 */
	Parameters parameters( final int[] coefficientsSize, final String matchingDone )
	{
		final Parameters p = new Parameters();

		p.numCoefficients = coefficientsSize;
		p.solverIterations = maxIterations;

		if ( matchingDone == null )
		{
			System.out.println( "The matches have no record of their parameters (matching-done.txt): they were written by an earlier version of match-intensities, or match-intensities did not finish. "
					+ "Solving the matches that are there, without a bleach factor." );
		}
		else
		{
			System.out.println( "Matches were computed with: " + matchingDone );

			p.bleachFactor = Parameters.bleachFactor( matchingDone );
			p.maskedBleaching = Parameters.maskedBleaching( matchingDone );

			if ( p.bleachFactor > 0 )
				System.out.println( "Matches were unbleached with factor " + p.bleachFactor + " (" + ( p.maskedBleaching ? "earlier views counted where they are valid: masks count" : "earlier views counted by their footprints" ) +
						"), storing both with the coefficients." );
		}

		return p;
	}

	public static void main(final String... args)
	{
		System.out.println(Arrays.toString(args));
		System.exit(new CommandLine(new IntensitySolver()).execute(args));
	}
}

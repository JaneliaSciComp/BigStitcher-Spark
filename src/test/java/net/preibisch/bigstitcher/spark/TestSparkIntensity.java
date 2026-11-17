/*-
 * #%L
 * Spark-based parallel BigStitcher project.
 * %%
 * Copyright (C) 2021 - 2024 Developers.
 * %%
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as
 * published by the Free Software Foundation, either version 2 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public
 * License along with this program.  If not, see
 * <http://www.gnu.org/licenses/gpl-2.0.html>.
 * #L%
 */
package net.preibisch.bigstitcher.spark;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.janelia.saalfeldlab.n5.N5Reader;
import org.janelia.saalfeldlab.n5.N5Writer;
import org.janelia.saalfeldlab.n5.imglib2.N5Utils;
import org.janelia.saalfeldlab.n5.universe.StorageFormat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import mpicbg.spim.data.sequence.ViewId;
import net.imglib2.Cursor;
import net.imglib2.FinalInterval;
import net.imglib2.RandomAccessibleInterval;
import net.imglib2.RealInterval;
import net.imglib2.algorithm.blocks.BlockAlgoUtils;
import net.imglib2.algorithm.blocks.BlockSupplier;
import net.imglib2.realtransform.AffineTransform3D;
import net.imglib2.type.numeric.real.DoubleType;
import net.imglib2.type.numeric.real.FloatType;
import net.imglib2.util.Intervals;
import net.imglib2.view.Views;
import net.preibisch.mvrecon.fiji.plugin.fusion.FusionGUI.FusionType;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.fiji.spimdata.boundingbox.BoundingBox;
import net.preibisch.mvrecon.fiji.spimdata.shear.Shear;
import net.preibisch.mvrecon.process.fusion.blk.BlkAffineFusion;
import net.preibisch.mvrecon.process.fusion.intensity.Coefficients;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityCorrection;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityCorrectionPipeline;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityCorrectionPipeline.Parameters;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityThresholds;
import net.preibisch.mvrecon.process.fusion.intensity.ViewPairCoefficientMatches;
import net.preibisch.mvrecon.process.fusion.intensity.ViewPairCoefficientMatchesIO;
import net.preibisch.mvrecon.process.fusion.transformed.TransformVirtual;
import picocli.CommandLine;
import util.URITools;

/**
 * {@code match-intensities} and {@code solve-intensities} on sheared (stage-scanned) views, which they refused until
 * multiview-reconstruction's intensity matching knew them: two sheared tiles that are cut out of one ground truth, the
 * second with a gain of 1.3. The matches the command writes are those of multiview-reconstruction's
 * {@code IntensityCorrectionPipeline} for the same dataset and parameters (histogram matching: identical; RANSAC draws
 * its samples from one random generator of the JVM, so only what does not depend on the draws is identical), and the
 * coefficients of {@code solve-intensities} are those of the pipeline's solve. The bleach factor and the bleaching rule
 * ({@code --bleachFactor}, {@code --maskedBleaching}) go from the matching to the coefficients and from there to
 * {@code fusion}, which counts with them. A selection without an overlapping pair is no error. For views without
 * shear the commands give what they gave before they called the pipeline.
 */
public class TestSparkIntensity
{
	static final ViewId TILE0 = new ViewId( 0, 0 );
	static final ViewId TILE1 = new ViewId( 0, 1 );
	static final List< ViewId > VIEWS = Arrays.asList( TILE0, TILE1 );

	static final long[] SIZE = new long[] { 96, 64, 24 };
	static final double SHEAR_X = 3.3;
	static final long[][] OFFSETS = new long[][] { { 0, 0, 0 }, { 60, 6, 0 } };

	// voxel size 0.2 x 0.2 x 0.5: the calibration scales z by 2.5
	static final double CAL_Z = 2.5;

	static final double GAIN = 1.3;

	/** what the commands are run with: 2 x 2 x 1 coefficient regions per view, images sampled at half the resolution */
	static final String[] MATCHING = new String[] { "--numCoefficients", "2,2,1", "--renderScale", "0.5", "--minNumCandidates", "100" };

	@TempDir
	Path tempDir;

	/** two sheared tiles, 36 pixels of overlap along the sheared axis; the second one has a gain */
	SpimData2 shearedDataset( final Path dir ) throws Exception
	{
		final Map< Integer, double[] > shear = new HashMap<>();
		shear.put( 0, new double[] { SHEAR_X, 0 } );
		shear.put( 1, new double[] { SHEAR_X, 0 } );

		final double[] voxel = new double[] { 0.2, 0.2, 0.5 };
		final ShearTestData.PixelValues truth = ShearTestData.tilesOfBeads( OFFSETS, shear );

		return ShearTestData.shearedDataset( dir, new long[][] { SIZE, SIZE }, new double[][] { voxel, voxel }, new int[] { 0 }, shear,
				new int[][] { { 1, 1, 1 }, { 2, 2, 1 } }, ( tp, setup, x, y, z ) -> ( int ) Math.round( ( setup == 1 ? GAIN : 1.0 ) * truth.get( tp, setup, x, y, z ) ), ShearTestData.translationsOfTiles( OFFSETS, CAL_Z ) );
	}

	/** a new directory for matches, as the URI the commands take (it ends with a slash) */
	String matchesURI( final String name ) throws Exception
	{
		final Path matches = tempDir.resolve( name );
		Files.createDirectories( matches );

		final String uri = matches.toUri().toString();
		assertTrue( uri.endsWith( "/" ) );

		return uri;
	}

	static String[] join( final String[] a, final String... b )
	{
		final String[] joined = Arrays.copyOf( a, a.length + b.length );
		System.arraycopy( b, 0, joined, a.length, b.length );

		return joined;
	}

	/** the parameters of multiview-reconstruction's pipeline that the matching command makes of its arguments */
	static Parameters matchingParameters( final String... args )
	{
		final SparkIntensityMatching command = new SparkIntensityMatching();
		new CommandLine( command ).parseArgs( join( new String[] { "-x", "dataset.xml", "-o", "matches/" }, args ) );

		return command.parameters();
	}

	/** the matches of all overlapping pairs as multiview-reconstruction's pipeline computes them, in memory */
	static List< ViewPairCoefficientMatches > pipelineMatches( final SpimData2 data, final List< ViewId > views, final Parameters p )
	{
		final Map< ViewId, RealInterval > bounds = IntensityCorrectionPipeline.bounds( data, views );
		final Map< ViewId, double[][] > footprints = IntensityCorrectionPipeline.footprints( data, views );
		final Map< ViewId, List< ViewId > > bleachers = IntensityCorrectionPipeline.bleachers( views, bounds, footprints, p.bleachFactor );

		final List< ViewPairCoefficientMatches > matches = new ArrayList<>();

		for ( final ViewId[] pair : IntensityCorrectionPipeline.overlappingPairs( views, bounds, footprints ) )
			matches.add( IntensityCorrectionPipeline.matchPair( data, pair[ 0 ], pair[ 1 ], null, bleachers, p ) );

		return matches;
	}

	/**
	 * The values of the matches of the pair of the two tiles as they are in a directory of matches: per pair of
	 * coefficient regions { coeff1, coeff2, numVoxels, l1, l2, l1, l2, ... }. Read from the file, because the type of
	 * the matches of a pair of coefficient regions ({@code IntensityMatcher.CoefficientMatch}) cannot be named outside
	 * the package of multiview-reconstruction's intensity matching.
	 */
	static List< double[] > values( final String matchesURI, final ViewId view0, final ViewId view1 ) throws Exception
	{
		final Path file = Paths.get( new URI( matchesURI ) ).resolve( String.format( "t%d_s%d--t%d_s%d.txt", view0.getTimePointId(), view0.getViewSetupId(), view1.getTimePointId(), view1.getViewSetupId() ) );
		final List< String > lines = Files.readAllLines( file );
		final List< double[] > values = new ArrayList<>();

		// the two views, then one line per pair of coefficient regions
		assertEquals( view0.getTimePointId() + " " + view0.getViewSetupId(), lines.get( 0 ).trim() );
		assertEquals( view1.getTimePointId() + " " + view1.getViewSetupId(), lines.get( 1 ).trim() );

		for ( final String line : lines.subList( 2, lines.size() ) )
			values.add( Arrays.stream( line.trim().split( "\\s+" ) ).mapToDouble( Double::parseDouble ).toArray() );

		return values;
	}

	/** writes matches as match-intensities does, into a new directory, and returns it as a URI */
	String write( final String name, final List< ViewPairCoefficientMatches > matches ) throws Exception
	{
		final String uri = matchesURI( name );

		for ( final ViewPairCoefficientMatches m : matches )
			new ViewPairCoefficientMatchesIO( new URI( uri ) ).write( m );

		return uri;
	}

	/** the number of pairs of coefficient regions that have matches */
	static int numMatched( final List< double[] > values )
	{
		int n = 0;

		for ( final double[] v : values )
			if ( v.length > 3 )
				++n;

		return n;
	}

	/** the coefficients of a view as a container holds them: all values in flat order (the gains, then the offsets) */
	static double[] storedCoefficients( final File container, final ViewId view ) throws Exception
	{
		try ( N5Reader reader = URITools.instantiateN5Reader( StorageFormat.N5, container.toURI() ) )
		{
			final RandomAccessibleInterval< DoubleType > img = N5Utils.open( reader, IntensityCorrection.getCoefficientsDatasetPath( "", "intensity", view.getViewSetupId(), view.getTimePointId() ) );
			final double[] values = new double[ ( int ) Intervals.numElements( img ) ];
			final Cursor< DoubleType > c = Views.flatIterable( img ).cursor();

			for ( int i = 0; i < values.length; ++i )
				values[ i ] = c.next().get();

			return values;
		}
	}

	static Map< ViewId, Coefficients > readCoefficients( final File container, final List< ViewId > views ) throws Exception
	{
		final Map< ViewId, Coefficients > coefficients = new HashMap<>();

		try ( N5Reader reader = URITools.instantiateN5Reader( StorageFormat.N5, container.toURI() ) )
		{
			for ( final ViewId view : views )
				coefficients.put( view, IntensityCorrection.readCoefficients( reader, "", "intensity", view ) );
		}

		return coefficients;
	}

	/** writes coefficients as solve-intensities does */
	static File writeCoefficients( final Path path, final Map< ViewId, Coefficients > coefficients ) throws Exception
	{
		try ( N5Writer writer = URITools.instantiateN5Writer( StorageFormat.N5, path.toUri() ) )
		{
			IntensityCorrection.writeCoefficients( writer, "", "intensity", coefficients );
		}

		return path.toFile();
	}

	static double maxDifference( final double[] a, final double[] b )
	{
		assertEquals( a.length, b.length );

		double max = 0;

		for ( int i = 0; i < a.length; ++i )
			max = Math.max( max, Math.abs( a[ i ] - b[ i ] ) );

		return max;
	}

	/**
	 * Runs match-intensities and solve-intensities and compares with multiview-reconstruction's pipeline on the same
	 * dataset and with the same parameters.
	 *
	 * @param identicalMatches whether the values of the matches are expected to be identical (histogram matching), or
	 *            only what does not depend on random draws (RANSAC)
	 * @return the container of the coefficients
	 */
	File matchAndSolve( final SpimData2 data, final String xml, final String name, final boolean identicalMatches, final String... matchingArgs ) throws Exception
	{
		final String matches = matchesURI( name + "-matches" );
		final File coefficients = tempDir.resolve( name + "-coefficients.n5" ).toFile();
		final String[] args = join( MATCHING, matchingArgs );

		StringBuilder output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SparkIntensityMatching(), output, join( new String[] { "-x", xml, "-o", matches, "--localSparkBindAddress" }, args ) ), output.toString() );
		assertTrue( output.toString().contains( "1 overlapping pairs of 2 views." ), output.toString() );

		final Parameters p = matchingParameters( args );

		// the record of the matching: the parameters of the pipeline
		assertTrue( IntensityThresholds.readDone( new URI( matches ) ).endsWith( " | " + p ), IntensityThresholds.readDone( new URI( matches ) ) );
		assertArrayEquals( new int[] { 2, 2, 1 }, new ViewPairCoefficientMatchesIO( new URI( matches ) ).readCoefficientsSize() );

		// the matches: those of the pipeline
		final List< ViewPairCoefficientMatches > expected = pipelineMatches( data, VIEWS, p );
		final ViewPairCoefficientMatches written = new ViewPairCoefficientMatchesIO( new URI( matches ) ).read( TILE0, TILE1 );

		assertEquals( 1, expected.size() );
		assertNotNull( written, name + ": no matches were written" );

		final List< double[] > expectedValues = values( write( name + "-pipeline-matches", expected ), TILE0, TILE1 ), writtenValues = values( matches, TILE0, TILE1 );

		assertEquals( expectedValues.size(), writtenValues.size(), name + ": pairs of coefficient regions" );
		assertTrue( numMatched( writtenValues ) >= 2, name + ": pairs of coefficient regions with matches " + numMatched( writtenValues ) );

		int numIdentical = 0;

		for ( int i = 0; i < expectedValues.size(); ++i )
		{
			// the pair of coefficient regions and the number of voxels both views see there
			assertArrayEquals( Arrays.copyOf( expectedValues.get( i ), 3 ), Arrays.copyOf( writtenValues.get( i ), 3 ), 0.0, name + ": pair of coefficient regions " + i );

			if ( identicalMatches )
				assertArrayEquals( expectedValues.get( i ), writtenValues.get( i ), 0.0, name + ": matches of the pair of coefficient regions " + i );

			if ( Arrays.equals( expectedValues.get( i ), writtenValues.get( i ) ) )
				++numIdentical;
		}

		// solve
		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new IntensitySolver(), output, "-x", xml, "--matchesPath", matches, "-o", coefficients.getAbsolutePath(), "--numCoefficients", "2,2,1" ), output.toString() );
		assertTrue( output.toString().contains( "Connected pairs: 1" ), output.toString() );

		// the solve of the pipeline, on the matches as they were written (in memory the matches of RANSAC differ by its draws)
		final IntensitySolver solver = new IntensitySolver();
		new CommandLine( solver ).parseArgs( "-x", xml, "--matchesPath", matches, "-o", coefficients.getAbsolutePath(), "--numCoefficients", "2,2,1" );

		final Parameters solveParameters = solver.parameters( new int[] { 2, 2, 1 }, IntensityThresholds.readDone( new URI( matches ) ) );

		assertEquals( p.bleachFactor, solveParameters.bleachFactor, 0.0 );
		assertEquals( p.maskedBleaching, solveParameters.maskedBleaching );

		final Map< ViewId, Coefficients > fromWritten = IntensityCorrectionPipeline.solve( Arrays.asList( written ), null, null, solveParameters );
		final Map< ViewId, Coefficients > fromMemory = IntensityCorrectionPipeline.solve( expected, null, null, solveParameters );

		final File referenceWritten = writeCoefficients( tempDir.resolve( name + "-pipeline.n5" ), fromWritten );
		final File referenceMemory = writeCoefficients( tempDir.resolve( name + "-pipeline-memory.n5" ), fromMemory );

		// the solve is not deterministic to the last bit (its optimizer runs in several threads): the same solve again
		final File referenceAgain = writeCoefficients( tempDir.resolve( name + "-pipeline-again.n5" ), IntensityCorrectionPipeline.solve( Arrays.asList( written ), null, null, solveParameters ) );

		double maxCoefficientDifference = 0, maxCoefficientDifferenceMemory = 0, solverNoise = 0;

		for ( final ViewId view : VIEWS )
		{
			final double[] solved = storedCoefficients( coefficients, view );

			assertEquals( 2 * 2 * 2 * 1, solved.length );

			maxCoefficientDifference = Math.max( maxCoefficientDifference, maxDifference( storedCoefficients( referenceWritten, view ), solved ) );
			maxCoefficientDifferenceMemory = Math.max( maxCoefficientDifferenceMemory, maxDifference( storedCoefficients( referenceMemory, view ), solved ) );
			solverNoise = Math.max( solverNoise, maxDifference( storedCoefficients( referenceWritten, view ), storedCoefficients( referenceAgain, view ) ) );
		}

		System.out.println( name + ": " + writtenValues.size() + " pairs of coefficient regions, " + numMatched( writtenValues ) + " with matches; " +
				( identicalMatches ? "the matches are identical to those of the pipeline" : "regions and numbers of voxels identical to the pipeline, the matches of " + numIdentical + " of them identical" ) +
				"; coefficients: within " + maxCoefficientDifference + " of the solve of the pipeline on the written matches, within " + maxCoefficientDifferenceMemory + " of the pipeline in memory (the same solve twice: " + solverNoise + ")" );

		assertEquals( 0.0, maxCoefficientDifference, 1e-6, name + ": coefficients against the solve of the pipeline on the same matches" );

		if ( identicalMatches )
			assertEquals( 0.0, maxCoefficientDifferenceMemory, 1e-6, name + ": coefficients against the pipeline in memory" );

		return coefficients;
	}

	/**
	 * Sheared views are matched and solved, the result is the one of multiview-reconstruction's pipeline: histogram
	 * matching and RANSAC. The gain of the second tile is found: after the correction the two tiles agree.
	 */
	@Test
	public void shearedViewsAsThePipelineOfMultiviewReconstruction() throws Exception
	{
		final SpimData2 data = shearedDataset( tempDir.resolve( "sheared" ) );
		final String xml = ShearTestData.shearedXml( tempDir.resolve( "sheared" ) ).toString();

		assertNotNull( Shear.of( data.getSequenceDescription().getViewSetups().get( 0 ) ) );
		assertNotNull( Shear.of( data.getSequenceDescription().getViewSetups().get( 1 ) ) );

		final File histogram = matchAndSolve( data, xml, "histogram", true, "--method", "HISTOGRAM" );
		final File ransac = matchAndSolve( data, xml, "ransac", false, "--method", "RANSAC" );

		// nothing is stored that the matching did not ask for
		for ( final File container : new File[] { histogram, ransac } )
			for ( final Coefficients c : readCoefficients( container, VIEWS ).values() )
			{
				assertEquals( 0.0, c.bleachFactor(), 0.0 );
				assertFalse( c.maskedBleaching() );
				assertTrue( Double.isNaN( c.threshold() ) );
			}

		// the coefficients bring the two tiles together: the ratio of the gains of the two views is about the gain of the second tile
		for ( final File container : new File[] { histogram, ransac } )
		{
			final double[] c0 = storedCoefficients( container, TILE0 ), c1 = storedCoefficients( container, TILE1 );
			double gain0 = 0, gain1 = 0;

			for ( int i = 0; i < 4; ++i )
			{
				gain0 += c0[ i ] / 4;
				gain1 += c1[ i ] / 4;
			}

			System.out.println( container.getName() + ": mean gain of the first tile " + gain0 + ", of the second " + gain1 + ", ratio " + gain0 / gain1 + " (the second tile is brighter by " + GAIN + ")" );

			assertEquals( GAIN, gain0 / gain1, 0.15, container.getName() );
		}
	}

	/**
	 * {@code --bleachFactor} and {@code --maskedBleaching}: the matches are those of the pipeline with these
	 * parameters, the record of the matching carries both, {@code solve-intensities} stores both with the coefficients
	 * of every view (as multiview-reconstruction stores them), and {@code fusion --intensityN5Path} reads them back and
	 * counts the earlier views with them: its volume is the one of multiview-reconstruction's fusion with the stored
	 * coefficients, and not the one of the same coefficients without their bleach factor.
	 */
	@Test
	public void bleachingOptionFromTheMatchingToTheFusion() throws Exception
	{
		final Path dir = tempDir.resolve( "bleaching" );
		final SpimData2 data = shearedDataset( dir );
		final String xml = ShearTestData.shearedXml( dir ).toString();

		// the default rule: an earlier view has bleached where its footprint is
		final File footprint = matchAndSolve( data, xml, "bleach", true, "--method", "HISTOGRAM", "--bleachFactor", "0.1" );

		for ( final Coefficients c : readCoefficients( footprint, VIEWS ).values() )
		{
			assertEquals( 0.1, c.bleachFactor(), 0.0 );
			assertFalse( c.maskedBleaching() );
		}

		// the masks count
		final File masked = matchAndSolve( data, xml, "bleach-masked", true, "--method", "HISTOGRAM", "--bleachFactor", "0.1", "--maskedBleaching" );

		for ( final Coefficients c : readCoefficients( masked, VIEWS ).values() )
		{
			assertEquals( 0.1, c.bleachFactor(), 0.0 );
			assertTrue( c.maskedBleaching() );
		}

		assertTrue( matchingParameters( "--bleachFactor", "0.1", "--maskedBleaching" ).toString().contains( "bleachFactor=0.1 maskedBleaching=true" ) );
		assertFalse( matchingParameters( "--bleachFactor", "0.1" ).toString().contains( "maskedBleaching" ) );

		// unbleaching changes the matches: the second tile was imaged after the first one
		final File without = matchAndSolve( data, xml, "no-bleach", true, "--method", "HISTOGRAM" );

		assertTrue( maxDifference( storedCoefficients( without, TILE1 ), storedCoefficients( footprint, TILE1 ) ) > 1e-3 );

		// without masks in the dataset the two rules count the same voxels
		assertEquals( 0.0, maxDifference( storedCoefficients( footprint, TILE1 ), storedCoefficients( masked, TILE1 ) ), 1e-6 );

		// the option alone has no effect, and says so
		final StringBuilder note = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SparkIntensityMatching(), note, join( new String[] { "-x", xml, "-o", matchesURI( "option-alone" ), "--maskedBleaching", "--localSparkBindAddress" }, MATCHING ) ), note.toString() );
		assertTrue( note.toString().contains( "without a --bleachFactor nothing is unbleached and it has no effect" ), note.toString() );

		// a bleach factor that the pipeline refuses fails before anything is computed
		final StringBuilder refused = new StringBuilder();
		TestShearedViews.run( new SparkIntensityMatching(), refused, join( new String[] { "-x", xml, "-o", matchesURI( "refused" ), "--bleachFactor", "1", "--localSparkBindAddress" }, MATCHING ) );
		assertTrue( refused.toString().contains( "bleach factor must be in [0, 1), but was 1.0" ), refused.toString() );

		//
		// fusion reads the bleach factor and the rule back with the coefficients
		//
		for ( final File coefficientsFile : new File[] { footprint, masked } )
		{
			final File container = tempDir.resolve( coefficientsFile.getName() + "-fused.zarr" ).toFile();

			StringBuilder output = new StringBuilder();
			assertEquals( 0, TestShearedViews.run( new CreateFusionContainer(), output,
					"-x", xml, "-o", container.getAbsolutePath(), "-s", "ZARR2", "-d", "FLOAT32", "--blockSize", "32,32,32", "-ds", "1,1,1" ), output.toString() );

			final long[] min = TestSparkShearFusion.boundingBox( container, "min" ), max = TestSparkShearFusion.boundingBox( container, "max" );
			final long[] dimensions = new FinalInterval( min, max ).dimensionsAsLongArray();

			output = new StringBuilder();
			assertEquals( 0, TestShearedViews.run( new SparkFusion(), output,
					"-o", container.getAbsolutePath(), "-s", "ZARR2", "-f", "AVG", "--blockScale", "2,2,1", "--intensityN5Path", coefficientsFile.getAbsolutePath(), "--localSparkBindAddress" ), output.toString() );

			final float[] fused = TestSparkShearFusion.fused( container, dimensions );
			final Map< ViewId, Coefficients > stored = readCoefficients( coefficientsFile, VIEWS );

			// the coefficients without their bleach factor: what a fusion that did not read it would apply
			final Map< ViewId, Coefficients > withoutBleaching = new HashMap<>();
			stored.forEach( ( view, c ) -> withoutBleaching.put( view, c.withBleachFactor( 0 ) ) );

			final int differences = TestSparkMaskedFusion.differing( fused, reference( data, min, max, stored ) );
			final int differencesWithout = TestSparkMaskedFusion.differing( fused, reference( data, min, max, withoutBleaching ) );

			System.out.println( coefficientsFile.getName() + ": fused with the stored coefficients, " + fused.length + " pixels, " + differences + " differ from the fusion of multiview-reconstruction with them, " +
					differencesWithout + " from its fusion without the bleach factor" );

			assertEquals( 0, differences, coefficientsFile.getName() + ": pixels that differ from the fusion of multiview-reconstruction with the stored coefficients" );
			assertTrue( differencesWithout > 1000, coefficientsFile.getName() + ": the fusion does not use the bleach factor (" + differencesWithout + " pixels differ)" );
		}
	}

	/** what multiview-reconstruction's fusion gives for the whole bounding box with coefficients (plain average) */
	static float[] reference( final SpimData2 data, final long[] bbMin, final long[] bbMax, final Map< ViewId, Coefficients > coefficients )
	{
		final HashMap< ViewId, AffineTransform3D > registrations = TransformVirtual.adjustAllTransforms( VIEWS, data.getViewRegistrations().getViewRegistrations(), Double.NaN, Double.NaN );
		final FinalInterval interval = new FinalInterval( bbMin, bbMax );

		final BlockSupplier< FloatType > blocks = BlkAffineFusion.init(
				null,
				data.getSequenceDescription().getImgLoader(),
				VIEWS,
				registrations,
				data.getSequenceDescription().getViewDescriptions(),
				FusionType.AVG,
				Double.NaN,
				null,
				1,
				coefficients,
				data.getViewMasks(),
				new BoundingBox( interval ),
				new FloatType(),
				new int[] { 32, 32, 32 } );

		return TestSparkShearFusion.copy( BlockAlgoUtils.arrayImg( blocks, new FinalInterval( interval.dimensionsAsLongArray() ) ) );
	}

	/**
	 * A selection without an overlapping pair of views is no error (it used to fail in Spark and to leave the Spark
	 * context open, so that the next command of the same JVM failed as well): nothing is matched, and a matching and
	 * a solve that follow run.
	 */
	@Test
	public void noOverlappingPair() throws Exception
	{
		final Path dir = tempDir.resolve( "nopair" );
		final SpimData2 data = shearedDataset( dir );
		final String xml = ShearTestData.shearedXml( dir ).toString();

		final String matches = matchesURI( "nopair-matches" );

		final StringBuilder output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SparkIntensityMatching(), output, join( new String[] { "-x", xml, "-o", matches, "-vi", "0,1", "--localSparkBindAddress" }, MATCHING ) ), output.toString() );

		assertTrue( output.toString().contains( "0 overlapping pairs of 1 views." ), output.toString() );
		assertTrue( output.toString().contains( "None of the 1 selected views overlap, there is nothing to match." ), output.toString() );
		assertFalse( output.toString().contains( "Exception" ), output.toString() );
		assertNull( new ViewPairCoefficientMatchesIO( new URI( matches ) ).read( TILE0, TILE1 ) );
		assertNotNull( IntensityThresholds.readDone( new URI( matches ) ) );

		// the next commands of this JVM start their Spark context
		matchAndSolve( data, xml, "after-nopair", true, "--method", "HISTOGRAM" );
	}

	/**
	 * Views without shear and without masks: the matches and the coefficients are those of the calls the commands made
	 * before they called the pipeline ({@code IntensityCorrection.matchHistograms}, {@code IntensityCorrection.solve}).
	 */
	@Test
	public void ordinaryViewsAsBefore() throws Exception
	{
		final Path dir = tempDir.resolve( "ordinary" );
		final SpimData2 data = MaskTestData.dataset( dir, 1, ( setup, tp, x, y, z ) -> ( int ) Math.round( ( setup == 1 ? GAIN : 1.0 ) * ShearTestData.beads( x + setup * MaskTestData.TILE_STEP, y, z ) ) );
		final String xml = MaskTestData.xml( dir ).toString();

		final String matches = matchesURI( "ordinary-matches" );
		final File coefficients = tempDir.resolve( "ordinary-coefficients.n5" ).toFile();

		StringBuilder output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SparkIntensityMatching(), output, join( new String[] { "-x", xml, "-o", matches, "--method", "HISTOGRAM", "--localSparkBindAddress" }, MATCHING ) ), output.toString() );

		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new IntensitySolver(), output, "-x", xml, "--matchesPath", matches, "-o", coefficients.getAbsolutePath(), "--numCoefficients", "2,2,1" ), output.toString() );
		assertFalse( output.toString().contains( "The matches have no record of their parameters" ), output.toString() );

		// what the commands called until they called the pipeline (defaults: minimal intensity 1, no maximal intensity, 1000 iterations of the solve)
		final ViewPairCoefficientMatches before = IntensityCorrection.matchHistograms( data, MaskTestData.TILE0, MaskTestData.TILE1, 0.5, new int[] { 2, 2, 1 }, 1, Double.NaN, 100 );
		final ViewPairCoefficientMatches written = new ViewPairCoefficientMatchesIO( new URI( matches ) ).read( MaskTestData.TILE0, MaskTestData.TILE1 );

		assertNotNull( written );

		final List< double[] > expectedValues = values( write( "ordinary-before-matches", Arrays.asList( before ) ), MaskTestData.TILE0, MaskTestData.TILE1 ), writtenValues = values( matches, MaskTestData.TILE0, MaskTestData.TILE1 );

		assertTrue( numMatched( writtenValues ) >= 2, "pairs of coefficient regions with matches: " + numMatched( writtenValues ) );
		assertEquals( expectedValues.size(), writtenValues.size() );

		for ( int i = 0; i < expectedValues.size(); ++i )
			assertArrayEquals( expectedValues.get( i ), writtenValues.get( i ), 0.0, "matches of the pair of coefficient regions " + i );

		final File reference = writeCoefficients( tempDir.resolve( "ordinary-before.n5" ), IntensityCorrection.solve( new int[] { 2, 2, 1 }, Arrays.asList( written ), 1000 ) );

		double maxCoefficientDifference = 0;

		for ( final ViewId view : new ViewId[] { MaskTestData.TILE0, MaskTestData.TILE1 } )
			maxCoefficientDifference = Math.max( maxCoefficientDifference, maxDifference( storedCoefficients( reference, view ), storedCoefficients( coefficients, view ) ) );

		System.out.println( "ordinary views: " + writtenValues.size() + " pairs of coefficient regions, " + numMatched( writtenValues ) + " with matches, identical to the earlier calls; coefficients within " + maxCoefficientDifference );

		assertEquals( 0.0, maxCoefficientDifference, 1e-6 );

		// matches without a record of their parameters (written by an earlier version of the command) are solved, without a bleach factor
		Files.delete( Paths.get( new URI( matches ) ).resolve( "matching-done.txt" ) );

		final File again = tempDir.resolve( "ordinary-again.n5" ).toFile();

		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new IntensitySolver(), output, "-x", xml, "--matchesPath", matches, "-o", again.getAbsolutePath(), "--numCoefficients", "2,2,1" ), output.toString() );
		assertTrue( output.toString().contains( "The matches have no record of their parameters (matching-done.txt)" ), output.toString() );
		assertEquals( 0.0, maxDifference( storedCoefficients( coefficients, MaskTestData.TILE1 ), storedCoefficients( again, MaskTestData.TILE1 ) ), 1e-6 );
	}
}

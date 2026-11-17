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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.janelia.saalfeldlab.n5.N5Reader;
import org.janelia.saalfeldlab.n5.N5Writer;
import org.janelia.saalfeldlab.n5.imglib2.N5Utils;
import org.janelia.saalfeldlab.n5.universe.StorageFormat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import mpicbg.spim.data.sequence.ViewId;
import net.imglib2.Cursor;
import net.imglib2.FinalInterval;
import net.imglib2.RandomAccessibleInterval;
import net.imglib2.algorithm.blocks.BlockAlgoUtils;
import net.imglib2.algorithm.blocks.BlockSupplier;
import net.imglib2.realtransform.AffineTransform3D;
import net.imglib2.type.numeric.real.FloatType;
import net.imglib2.view.Views;
import net.preibisch.mvrecon.fiji.plugin.fusion.FusionGUI.FusionType;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.fiji.spimdata.boundingbox.BoundingBox;
import net.preibisch.mvrecon.process.fusion.blk.BlkAffineFusion;
import net.preibisch.mvrecon.process.fusion.blk.ShearedViews;
import net.preibisch.mvrecon.process.fusion.intensity.Coefficients;
import net.preibisch.mvrecon.process.fusion.intensity.IntensityCorrection;
import net.preibisch.mvrecon.process.fusion.transformed.TransformVirtual;
import util.URITools;

/**
 * {@code fusion} of sheared (stage-scanned) views: two tiles that are cut out of one ground truth, side by side along
 * the sheared axis (3.3 px per plane along x), with 36 px of overlap; the second tile is brighter by 400, so that it
 * shows which view a fused pixel comes from. The image of each is its canvas, of which the raw stack is 58%, the rest
 * is padding (zeros); the ground truth is nowhere below 150. The volume the command writes is, pixel for pixel, what
 * multiview-reconstruction's {@code BlkAffineFusion} gives for the whole bounding box, and no pixel of it holds padding
 * (a value between 0 and the ground truth). What is not available for sheared views is refused before anything is
 * computed, and what the fusion does differently for them is said once.
 */
public class TestSparkShearFusion
{
	static final ViewId TILE0 = new ViewId( 0, 0 );
	static final ViewId TILE1 = new ViewId( 0, 1 );

	static final long[] SIZE = new long[] { 96, 64, 24 };
	static final double SHEAR_X = 3.3;
	static final long[][] OFFSETS = new long[][] { { 0, 0, 0 }, { 60, 6, 0 } };

	// voxel size 0.2 x 0.2 x 0.5: the calibration scales z by 2.5
	static final double CAL_Z = 2.5;

	@TempDir
	Path tempDir;

	Path xml;
	SpimData2 data;

	@BeforeEach
	void buildFixture() throws Exception
	{
		final Map< Integer, double[] > shear = new HashMap<>();
		shear.put( 0, new double[] { SHEAR_X, 0 } );
		shear.put( 1, new double[] { SHEAR_X, 0 } );

		final double[] voxel = new double[] { 0.2, 0.2, 0.5 };
		final ShearTestData.PixelValues truth = ShearTestData.tilesOfBeads( OFFSETS, shear );

		data = ShearTestData.shearedDataset( tempDir, new long[][] { SIZE, SIZE }, new double[][] { voxel, voxel }, new int[] { 0 }, shear,
				new int[][] { { 1, 1, 1 }, { 2, 2, 1 } }, ( tp, setup, x, y, z ) -> truth.get( tp, setup, x, y, z ) + 400 * setup, ShearTestData.translationsOfTiles( OFFSETS, CAL_Z ) );
		xml = ShearTestData.shearedXml( tempDir );
	}

	/** a new, empty container for the fused volume of all views (32-bit, blocks of 32 x 32 x 32) */
	File container( final String name ) throws Exception
	{
		final File container = tempDir.resolve( name + ".zarr" ).toFile();
		final StringBuilder output = new StringBuilder();

		assertEquals( 0, TestShearedViews.run( new CreateFusionContainer(), output,
				"-x", xml.toString(), "-o", container.getAbsolutePath(), "-s", "ZARR2", "-d", "FLOAT32", "--blockSize", "32,32,32", "-ds", "1,1,1", "-ds", "2,2,2" ), output.toString() );

		return container;
	}

	static long[] boundingBox( final File container, final String minOrMax ) throws Exception
	{
		try ( N5Reader reader = URITools.instantiateN5Reader( StorageFormat.ZARR2, container.toURI() ) )
		{
			return reader.getAttribute( "/", "Bigstitcher-Spark/Boundingbox_" + minOrMax, long[].class );
		}
	}

	/** the fused volume a container holds (OME-Zarr is 5D and starts at 0), copied */
	static float[] fused( final File container, final long[] dimensions ) throws Exception
	{
		try ( N5Reader reader = URITools.instantiateN5Reader( StorageFormat.ZARR2, container.toURI() ) )
		{
			final RandomAccessibleInterval< FloatType > img = Views.hyperSlice( Views.hyperSlice( N5Utils.< FloatType >open( reader, "/0" ), 4, 0 ), 3, 0 );

			assertArrayEquals( dimensions, img.dimensionsAsLongArray() );

			return copy( img );
		}
	}

	static float[] copy( final RandomAccessibleInterval< FloatType > img )
	{
		final float[] values = new float[ ( int ) ( img.dimension( 0 ) * img.dimension( 1 ) * img.dimension( 2 ) ) ];
		final Cursor< FloatType > c = Views.flatIterable( img ).cursor();

		for ( int i = 0; i < values.length; ++i )
			values[ i ] = c.next().get();

		return values;
	}

	/**
	 * What multiview-reconstruction's block-based affine fusion gives for the whole bounding box at once, called as
	 * the command calls it for every block.
	 */
	float[] reference( final FusionType fusionType, final long[] bbMin, final long[] bbMax, final Map< ViewId, Coefficients > coefficients )
	{
		final List< ViewId > views = Arrays.asList( TILE0, TILE1 );
		final HashMap< ViewId, AffineTransform3D > registrations = TransformVirtual.adjustAllTransforms( views, data.getViewRegistrations().getViewRegistrations(), Double.NaN, Double.NaN );
		final FinalInterval interval = new FinalInterval( bbMin, bbMax );

		final BlockSupplier< FloatType > blocks = BlkAffineFusion.initWithIntensityCoefficients(
				null,
				data.getSequenceDescription().getImgLoader(),
				views,
				registrations,
				data.getSequenceDescription().getViewDescriptions(),
				fusionType,
				Double.NaN,
				null,
				1,
				coefficients,
				new BoundingBox( interval ),
				new FloatType(),
				new int[] { 32, 32, 32 } );

		return copy( BlockAlgoUtils.arrayImg( blocks, new FinalInterval( interval.dimensionsAsLongArray() ) ) );
	}

	static int count( final String text, final String part )
	{
		int n = 0;

		for ( int i = text.indexOf( part ); i >= 0; i = text.indexOf( part, i + 1 ) )
			++n;

		return n;
	}

	/**
	 * Average, the first view wins, the pixel deepest inside its view wins and the pixel closest to the centre of its
	 * view wins: the volume of the command is the one of multiview-reconstruction's fusion, pixel for pixel; it has data
	 * and holds no padding. What to expect of "closest pixel wins" with sheared views is said once. Intensity
	 * coefficients of sheared views are what multiview-reconstruction makes of them: a build that does not apply them
	 * yet has a warning for it, which the command then prints once, and the volume is the one without coefficients; a
	 * build without that warning applies them. Prefetching does not change the result.
	 */
	@Test
	public void fusedVolumeOfMultiviewReconstruction() throws Exception
	{
		// coefficients that double the intensities of both tiles where they are applied
		final File coefficientsFile = tempDir.resolve( "coefficients.n5" ).toFile();
		final Map< ViewId, Coefficients > coefficients = new HashMap<>();
		coefficients.put( TILE0, new Coefficients( new double[][] { { 2.0 }, { 0.0 } }, 1, 1, 1 ) );
		coefficients.put( TILE1, new Coefficients( new double[][] { { 2.0 }, { 0.0 } }, 1, 1, 1 ) );

		try ( N5Writer writer = URITools.instantiateN5Writer( StorageFormat.N5, coefficientsFile.toURI() ) )
		{
			IntensityCorrection.writeCoefficients( writer, "", "intensity", coefficients );
		}

		final List< float[] > volumes = new ArrayList<>();

		for ( final FusionType type : new FusionType[] { FusionType.AVG, FusionType.LOWEST_VIEWID_WINS, FusionType.DEEPEST_INSIDE_WINS, FusionType.CLOSEST_PIXEL_WINS } )
		{
			final File container = container( type.name() );
			final long[] min = boundingBox( container, "min" ), max = boundingBox( container, "max" );
			final long[] dimensions = new FinalInterval( min, max ).dimensionsAsLongArray();

			// the box around the two footprints: from the first pixel of the first tile to the last pixel of the second one
			assertEquals( 0.0, min[ 0 ], 1.5 );
			assertEquals( 60 + 95 + SHEAR_X * 23, max[ 0 ], 1.5 );

			final List< String > args = new ArrayList<>( Arrays.asList( "-o", container.getAbsolutePath(), "-s", "ZARR2", "-f", type.name(), "--blockScale", "2,2,1", "--localSparkBindAddress" ) );

			if ( type == FusionType.AVG )
				args.addAll( Arrays.asList( "--intensityN5Path", coefficientsFile.getAbsolutePath() ) );

			if ( type == FusionType.DEEPEST_INSIDE_WINS )
				args.add( "--prefetch" );

			final StringBuilder output = new StringBuilder();
			assertEquals( 0, TestShearedViews.run( new SparkFusion(), output, args.toArray( new String[ 0 ] ) ), output.toString() );

			// several blocks
			assertTrue( output.toString().contains( "numJobs = " ) && !output.toString().contains( "numJobs = 1\n" ), type.name() );

			// said once, by the driver
			assertEquals( type == FusionType.CLOSEST_PIXEL_WINS ? 1 : 0, count( output.toString(), ShearedViews.closestPixelWinsWarning ), type.name() );

			if ( type == FusionType.DEEPEST_INSIDE_WINS )
				assertTrue( output.toString().contains( "Prefetching: " ), type.name() );

			final float[] fused = fused( container, dimensions );
			final float[] expected = reference( type, min, max, type == FusionType.AVG ? coefficients : null );

			// the coefficients of sheared views are applied
			if ( type == FusionType.AVG )
				assertFalse( Arrays.equals( fused, reference( type, min, max, null ) ), "the volume without coefficients" );

			int withData = 0, differences = 0, padding = 0;

			for ( int i = 0; i < fused.length; ++i )
			{
				if ( Float.floatToIntBits( fused[ i ] ) != Float.floatToIntBits( expected[ i ] ) )
					++differences;

				if ( fused[ i ] != 0 )
					++withData;

				// the ground truth is above 150 everywhere, the padding is 0: a value in between is interpolated padding
				if ( fused[ i ] != 0 && fused[ i ] < 150 )
					++padding;
			}

			System.out.println( type + ": " + fused.length + " pixels, " + withData + " with data, " + differences + " differ from the fusion of multiview-reconstruction, " + padding + " hold padding" );

			assertEquals( 0, differences, type + ": pixels that differ from the fusion of multiview-reconstruction" );
			assertEquals( 0, padding, type + ": pixels that hold padding" );
			assertTrue( withData > 0.3 * fused.length && withData < 0.8 * fused.length, type + ": " + withData + " of " + fused.length );

			// where only the padding of a canvas lies there is nothing: beyond the first planes of the second tile, and
			// before the last planes of the first one; in the tiles there is data
			final int w = ( int ) dimensions[ 0 ], h = ( int ) dimensions[ 1 ];

			assertEquals( 0f, fused[ ( int ) ( ( 2 - min[ 2 ] ) * h + ( 30 - min[ 1 ] ) ) * w + ( int ) ( 215 - min[ 0 ] ) ], type.name() );
			assertEquals( 0f, fused[ ( int ) ( ( 55 - min[ 2 ] ) * h + ( 30 - min[ 1 ] ) ) * w + ( int ) ( 20 - min[ 0 ] ) ], type.name() );

			final float inFirstTile = fused[ ( int ) ( ( 25 - min[ 2 ] ) * h + ( 30 - min[ 1 ] ) ) * w + ( int ) ( 45 - min[ 0 ] ) ];
			assertTrue( inFirstTile > 150 && inFirstTile < ( type == FusionType.AVG ? 2400 : 1200 ), type + ": " + inFirstTile );

			volumes.add( fused );
		}

		// the four rules give four volumes (the second tile is brighter than the first one)
		for ( int i = 0; i < volumes.size(); ++i )
			for ( int j = i + 1; j < volumes.size(); ++j )
				assertFalse( Arrays.equals( volumes.get( i ), volumes.get( j ) ) );
	}

	/**
	 * What is not available for sheared views is refused before anything is computed: the content-based fusion types
	 * (with the message of multiview-reconstruction) and the thin-plate-spline fusion.
	 */
	@Test
	public void refusals() throws Exception
	{
		final File container = container( "refused" );
		final long[] dimensions = new FinalInterval( boundingBox( container, "min" ), boundingBox( container, "max" ) ).dimensionsAsLongArray();

		for ( final FusionType type : new FusionType[] { FusionType.AVG_CONTENT, FusionType.AVG_BLEND_CONTENT } )
		{
			final StringBuilder output = new StringBuilder();
			TestShearedViews.run( new SparkFusion(), output, "-o", container.getAbsolutePath(), "-s", "ZARR2", "-f", type.name(), "--localSparkBindAddress" );

			assertTrue( output.toString().contains( ShearedViews.refusal( type ) ), output.toString() );
			assertTrue( output.toString().contains( "The content-based fusion (" + type + ") is not available for sheared views yet" ), output.toString() );
			assertFalse( output.toString().contains( "numJobs" ), output.toString() );
		}

		final StringBuilder output = new StringBuilder();
		TestShearedViews.run( new SparkFusion(), output, "-o", container.getAbsolutePath(), "-s", "ZARR2", "-fm", "THIN_PLATE_SPLINE", "--localSparkBindAddress" );

		assertTrue( output.toString().contains( "FusionMethod.THIN_PLATE_SPLINE: not available for sheared (stage-scanned) views yet, and 2 of the view setups of this dataset are sheared (e.g. view setup 0)." ), output.toString() );
		assertFalse( output.toString().contains( "Please split the dataset first" ), output.toString() );
		assertFalse( output.toString().contains( "numJobs" ), output.toString() );

		// nothing was written
		for ( final float value : fused( container, dimensions ) )
			assertEquals( 0f, value );

		// the new rule is an option of the command
		final StringBuilder help = new StringBuilder();
		TestShearedViews.run( new SparkFusion(), help, "--help" );
		assertTrue( help.toString().contains( "DEEPEST_INSIDE_WINS" ), help.toString() );
	}
}

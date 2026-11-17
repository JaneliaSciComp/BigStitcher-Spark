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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.stream.Stream;

import org.janelia.saalfeldlab.n5.N5Reader;
import org.janelia.saalfeldlab.n5.imglib2.N5Utils;
import org.janelia.saalfeldlab.n5.universe.StorageFormat;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import mpicbg.spim.data.sequence.ViewId;
import net.imglib2.Cursor;
import net.imglib2.FinalInterval;
import net.imglib2.RandomAccessibleInterval;
import net.imglib2.algorithm.blocks.BlockAlgoUtils;
import net.imglib2.algorithm.blocks.BlockSupplier;
import net.imglib2.realtransform.AffineTransform3D;
import net.imglib2.type.numeric.integer.UnsignedByteType;
import net.imglib2.type.numeric.real.FloatType;
import net.imglib2.view.Views;
import net.preibisch.mvrecon.fiji.plugin.fusion.FusionGUI.FusionType;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.fiji.spimdata.XmlIoSpimData2;
import net.preibisch.mvrecon.fiji.spimdata.boundingbox.BoundingBox;
import net.preibisch.mvrecon.fiji.spimdata.masks.MaskStore;
import net.preibisch.mvrecon.fiji.spimdata.masks.MaskTools;
import net.preibisch.mvrecon.fiji.spimdata.masks.ViewMasks;
import net.preibisch.mvrecon.process.fusion.blk.BlkAffineFusion;
import net.preibisch.mvrecon.process.fusion.blk.MaskedViews;
import net.preibisch.mvrecon.process.fusion.transformed.TransformVirtual;
import util.URITools;

/**
 * {@code fusion} of views with masks: two tiles side by side with 20 pixels of overlap ({@link MaskTestData}), whose
 * masks are boxes, or stored masks in {@code masks.zarr} next to the XML. The pixels that the masks call invalid hold
 * a value far above everything else. The volume the command writes is, pixel for pixel, what
 * multiview-reconstruction's {@code BlkAffineFusion} gives with the masks of the dataset for the whole bounding box,
 * and nothing of a masked pixel is in it. Blending towards the edge of a mask does not exist: the default fusion type
 * falls back to the plain average with a message, a type that is not available and was asked for is refused before
 * anything is computed, as is the thin-plate-spline fusion. The coverage masks are where the fusion has data.
 */
public class TestSparkMaskedFusion
{
	@TempDir
	Path tempDir;

	@AfterEach
	public void resetStore()
	{
		MaskStore.existenceCheckMillis = 2000;
	}

	static final List< ViewId > VIEWS = Arrays.asList( MaskTestData.TILE0, MaskTestData.TILE1 );

	/** a new, empty container for the fused volume of all views of the dataset in {@code dir} (blocks of 32 x 32 x 16) */
	static File container( final Path dir, final String name, final String dataType ) throws Exception
	{
		final File container = dir.resolve( name + ".zarr" ).toFile();
		final StringBuilder output = new StringBuilder();

		assertEquals( 0, TestShearedViews.run( new CreateFusionContainer(), output,
				"-x", MaskTestData.xml( dir ).toString(), "-o", container.getAbsolutePath(), "-s", "ZARR2", "-d", dataType, "--minIntensity", "0", "--maxIntensity", "255", "--blockSize", "32,32,16", "-ds", "1,1,1" ), output.toString() );

		return container;
	}

	/**
	 * What multiview-reconstruction's block-based affine fusion gives for the whole bounding box at once, called as
	 * the command calls it for every block.
	 *
	 * @param masks the masks of the dataset, {@code null} to fuse without them
	 */
	static float[] reference( final SpimData2 data, final List< ViewId > views, final FusionType fusionType, final long[] bbMin, final long[] bbMax, final ViewMasks masks )
	{
		final HashMap< ViewId, AffineTransform3D > registrations = TransformVirtual.adjustAllTransforms( views, data.getViewRegistrations().getViewRegistrations(), Double.NaN, Double.NaN );
		final FinalInterval interval = new FinalInterval( bbMin, bbMax );

		final BlockSupplier< FloatType > blocks = BlkAffineFusion.init(
				null,
				data.getSequenceDescription().getImgLoader(),
				views,
				registrations,
				data.getSequenceDescription().getViewDescriptions(),
				fusionType,
				Double.NaN,
				null,
				1,
				null,
				masks,
				new BoundingBox( interval ),
				new FloatType(),
				new int[] { 32, 32, 16 } );

		return TestSparkShearFusion.copy( BlockAlgoUtils.arrayImg( blocks, new FinalInterval( interval.dimensionsAsLongArray() ) ) );
	}

	static int differing( final float[] a, final float[] b )
	{
		int n = 0;

		for ( int i = 0; i < a.length; ++i )
			if ( Float.floatToIntBits( a[ i ] ) != Float.floatToIntBits( b[ i ] ) )
				++n;

		return n;
	}

	static float max( final float[] values )
	{
		float max = -Float.MAX_VALUE;

		for ( final float v : values )
			max = Math.max( max, v );

		return max;
	}

	static int withData( final float[] values )
	{
		int n = 0;

		for ( final float v : values )
			if ( v != 0 )
				++n;

		return n;
	}

	/**
	 * Average, the first view wins, the pixel closest to the centre of its view wins and the pixel deepest inside its
	 * view wins, for masks made of boxes and for stored masks: the volume of the command is the one of
	 * multiview-reconstruction's fusion with the masks, pixel for pixel, and it holds nothing of a masked pixel (the
	 * same fusion without the masks does). The tasks find the masks with the XML they load: nothing but the path of
	 * the container is given to the command.
	 */
	@Test
	public void fusedVolumeOfMultiviewReconstruction() throws Exception
	{
		for ( final boolean stored : new boolean[] { false, true } )
		{
			final Path dir = tempDir.resolve( stored ? "stored" : "boxes" );
			final SpimData2 data = MaskTestData.dataset( dir, MaskTestData.definitions( stored ) );

			MaskTestData.addMasks( data, dir, stored );

			assertEquals( stored, Files.exists( dir.resolve( MaskStore.CONTAINER ) ) );

			// what every task works with: the dataset as the XML gives it
			final SpimData2 loaded = new XmlIoSpimData2().load( MaskTestData.xml( dir ).toUri() );

			assertTrue( loaded.getViewMasks().hasMask( MaskTestData.TILE0 ) && loaded.getViewMasks().hasMask( MaskTestData.TILE1 ) );

			for ( final FusionType type : new FusionType[] { FusionType.AVG, FusionType.LOWEST_VIEWID_WINS, FusionType.CLOSEST_PIXEL_WINS, FusionType.DEEPEST_INSIDE_WINS } )
			{
				final String name = type + ( stored ? ", stored masks" : ", boxes" );
				final File container = container( dir, type.name(), "FLOAT32" );
				final long[] min = TestSparkShearFusion.boundingBox( container, "min" ), max = TestSparkShearFusion.boundingBox( container, "max" );
				final long[] dimensions = new FinalInterval( min, max ).dimensionsAsLongArray();

				final StringBuilder output = new StringBuilder();
				assertEquals( 0, TestShearedViews.run( new SparkFusion(), output, "-o", container.getAbsolutePath(), "-s", "ZARR2", "-f", type.name(), "--blockScale", "1,1,1", "--localSparkBindAddress" ), output.toString() );

				// several blocks, and the masks are announced once
				assertTrue( output.toString().contains( "numJobs = " ) && !output.toString().contains( "numJobs = 1\n" ), name );
				assertEquals( 1, TestSparkShearFusion.count( output.toString(), "2 of the 2 views that are fused have a mask (e.g. tpId=0 setupId=0), they are fused inside their masks:" ), name );
				assertFalse( output.toString().contains( "is used instead" ), name );

				final float[] fused = TestSparkShearFusion.fused( container, dimensions );
				final float[] expected = reference( loaded, VIEWS, type, min, max, loaded.getViewMasks() );
				final float[] unmasked = reference( loaded, VIEWS, type, min, max, null );

				final int differences = differing( fused, expected );

				System.out.println( name + ": " + fused.length + " pixels, " + withData( fused ) + " with data, " + differences + " differ from the fusion of multiview-reconstruction with masks, " +
						differing( fused, unmasked ) + " from its fusion without masks; maximum " + max( fused ) + " (without masks " + max( unmasked ) + ")" );

				assertEquals( 0, differences, name + ": pixels that differ from the fusion of multiview-reconstruction" );

				// nothing of a masked pixel: every valid pixel is below MAX_VALUE, the masked ones hold POISON
				assertTrue( max( fused ) < MaskTestData.MAX_VALUE, name + ": " + max( fused ) );
				assertTrue( max( unmasked ) > MaskTestData.MAX_VALUE, name + ": the fusion without masks holds masked pixels, " + max( unmasked ) );
				assertTrue( withData( fused ) > 0.5 * fused.length, name + ": " + withData( fused ) + " of " + fused.length );
			}
		}
	}

	/**
	 * The default fusion type (average with blending) is not available for views with masks: without {@code -f} the
	 * command says so and fuses with the plain average; a type that is not available and was asked for is an error
	 * before anything is computed (the messages are those of multiview-reconstruction); the thin-plate-spline fusion
	 * refuses a dataset with masks. Views without a mask are fused as always, with blending by default.
	 */
	@Test
	public void blendingFallbackAndRefusals() throws Exception
	{
		final Path dir = tempDir.resolve( "fallback" );
		final SpimData2 data = MaskTestData.dataset( dir, new MaskTestData.Pixels[] { MaskTestData.BOXES_0, MaskTestData.EVERYTHING } );

		// only the first tile has a mask
		MaskTestData.addMasks( data, dir, false );
		assertEquals( 1, MaskTools.removeMasks( data, Arrays.asList( MaskTestData.TILE1 ) ) );
		assertTrue( new XmlIoSpimData2().save( data, MaskTestData.xml( dir ).toUri() ) );

		final SpimData2 loaded = new XmlIoSpimData2().load( MaskTestData.xml( dir ).toUri() );

		assertTrue( loaded.getViewMasks().hasMask( MaskTestData.TILE0 ) );
		assertFalse( loaded.getViewMasks().hasMask( MaskTestData.TILE1 ) );

		// 1. no fusion type asked for: the plain average, with the message of multiview-reconstruction
		File container = container( dir, "default", "FLOAT32" );
		final long[] min = TestSparkShearFusion.boundingBox( container, "min" ), max = TestSparkShearFusion.boundingBox( container, "max" );
		final long[] dimensions = new FinalInterval( min, max ).dimensionsAsLongArray();

		StringBuilder output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SparkFusion(), output, "-o", container.getAbsolutePath(), "-s", "ZARR2", "--blockScale", "1,1,1", "--localSparkBindAddress" ), output.toString() );

		assertEquals( 1, TestSparkShearFusion.count( output.toString(), MaskedViews.fallbackMessage( FusionType.AVG_BLEND, FusionType.AVG ) ), output.toString() );
		assertTrue( output.toString().contains( "Views with masks are selected: AVG_BLEND is not available for them yet" ) && output.toString().contains( "AVG is used instead." ), output.toString() );
		assertTrue( output.toString().contains( "1 of the 2 views that are fused have a mask (e.g. tpId=0 setupId=0)" ), output.toString() );

		final float[] fused = TestSparkShearFusion.fused( container, dimensions );

		assertEquals( 0, differing( fused, reference( loaded, VIEWS, FusionType.AVG, min, max, loaded.getViewMasks() ) ), "the plain average of multiview-reconstruction with masks" );
		assertTrue( withData( fused ) > 0.5 * fused.length );

		// 2. a type that is not available with masks and was asked for: an error, nothing is computed or written
		for ( final FusionType type : new FusionType[] { FusionType.AVG_BLEND, FusionType.AVG_BLEND_CONTENT, FusionType.AVG_CONTENT } )
		{
			container = container( dir, "refused_" + type, "FLOAT32" );

			output = new StringBuilder();
			TestShearedViews.run( new SparkFusion(), output, "-o", container.getAbsolutePath(), "-s", "ZARR2", "-f", type.name(), "--localSparkBindAddress" );

			assertNotNull( MaskedViews.refusal( type ) );
			assertTrue( output.toString().contains( MaskedViews.refusal( type ) + " Nothing was computed." ), output.toString() );
			assertFalse( output.toString().contains( "numJobs" ), output.toString() );
			assertFalse( output.toString().contains( "is used instead" ), output.toString() );
			assertEquals( 0, withData( TestSparkShearFusion.fused( container, dimensions ) ), type.name() );
		}

		// 3. the thin-plate-spline fusion does not know masks: refused, before the message about split datasets
		container = container( dir, "tps", "FLOAT32" );

		output = new StringBuilder();
		TestShearedViews.run( new SparkFusion(), output, "-o", container.getAbsolutePath(), "-s", "ZARR2", "-fm", "THIN_PLATE_SPLINE", "-f", "CLOSEST_PIXEL_WINS", "--localSparkBindAddress" );

		assertTrue( output.toString().contains( "FusionMethod.THIN_PLATE_SPLINE: not available for views with masks yet, and 1 of the 2 views of this dataset have a mask (e.g. tpId=0 setupId=0)." ), output.toString() );
		assertFalse( output.toString().contains( "Please split the dataset first" ), output.toString() );
		assertFalse( output.toString().contains( "numJobs" ), output.toString() );
		assertEquals( 0, withData( TestSparkShearFusion.fused( container, dimensions ) ) );

		// 4. only the view without a mask is fused: nothing changes, the default is the average with blending
		container = container( dir, "unmasked", "FLOAT32" );

		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SparkFusion(), output, "-o", container.getAbsolutePath(), "-s", "ZARR2", "--blockScale", "1,1,1", "-t", "0", "-c", "0", "-vi", "0,1", "--localSparkBindAddress" ), output.toString() );

		assertTrue( output.toString().contains( "FusionType: AVG_BLEND" ), output.toString() );
		assertFalse( output.toString().contains( "have a mask" ), output.toString() );
		assertFalse( output.toString().contains( "is used instead" ), output.toString() );

		final List< ViewId > second = Arrays.asList( MaskTestData.TILE1 );

		assertEquals( 0, differing( TestSparkShearFusion.fused( container, dimensions ), reference( loaded, second, FusionType.AVG_BLEND, min, max, null ) ), "the blended fusion of the view without a mask" );

		// the masks of the fused views are what counts, as a static rule
		assertEquals( FusionType.AVG_BLEND, SparkFusion.maskedViewsFusionType( loaded, second, FusionType.AVG_BLEND, false ) );
		assertEquals( FusionType.AVG, SparkFusion.maskedViewsFusionType( loaded, VIEWS, FusionType.AVG_BLEND, false ) );
		assertNull( SparkFusion.maskedViewsFusionType( loaded, VIEWS, FusionType.AVG_BLEND, true ) );
		assertEquals( FusionType.MAX_INTENSITY, SparkFusion.maskedViewsFusionType( loaded, VIEWS, FusionType.MAX_INTENSITY, true ) );
	}

	/**
	 * Where a view covers the fused image by definition: a fused pixel lies inside the image of the view, and all
	 * pixels of the view that the n-linear interpolation at that position reads (the 2 x 2 x 2 pixels from the
	 * position on, beyond the image its border pixels) are valid.
	 *
	 * @param definitions the valid pixels of the two tiles, {@code null} = all
	 */
	static boolean[] covered( final long[] min, final long[] dimensions, final MaskTestData.Pixels[] definitions )
	{
		final boolean[] covered = new boolean[ ( int ) ( dimensions[ 0 ] * dimensions[ 1 ] * dimensions[ 2 ] ) ];
		final long[] size = MaskTestData.SIZE;

		int i = 0;

		for ( long z = min[ 2 ]; z < min[ 2 ] + dimensions[ 2 ]; ++z )
			for ( long y = min[ 1 ]; y < min[ 1 ] + dimensions[ 1 ]; ++y )
				for ( long x = min[ 0 ]; x < min[ 0 ] + dimensions[ 0 ]; ++x, ++i )
					for ( int tile = 0; tile < 2 && !covered[ i ]; ++tile )
					{
						// the pixel of the tile (the tiles are translated by whole pixels along x)
						final long px = x - tile * MaskTestData.TILE_STEP;

						if ( px < 0 || px > size[ 0 ] - 1 || y < 0 || y > size[ 1 ] - 1 || z < 0 || z > size[ 2 ] - 1 )
							continue;

						boolean valid = true;

						if ( definitions != null )
							for ( int dz = 0; dz <= 1; ++dz )
								for ( int dy = 0; dy <= 1; ++dy )
									for ( int dx = 0; dx <= 1; ++dx )
										valid &= definitions[ tile ].valid( Math.min( px + dx, size[ 0 ] - 1 ), Math.min( y + dy, size[ 1 ] - 1 ), Math.min( z + dz, size[ 2 ] - 1 ) );

						covered[ i ] = valid;
					}

		return covered;
	}

	/**
	 * {@code --coverageMasks} uses the masks of the views: a view covers a pixel where it has data and all pixels of
	 * the view that the interpolation at that position reads are valid (the rule of the fusion), for boxes and for
	 * stored masks; without masks the coverage is where the views are, as always. Wherever the plain average of the
	 * views has data, the coverage is set.
	 */
	@Test
	public void coverageMasksUseTheMasksOfTheViews() throws Exception
	{
		for ( final boolean stored : new boolean[] { false, true } )
		{
			final Path dir = tempDir.resolve( stored ? "coverageStored" : "coverageBoxes" );
			final SpimData2 data = MaskTestData.dataset( dir, null );
			final String name = stored ? "stored masks" : "boxes";

			// before the dataset has masks: where the two tiles are
			File container = container( dir, "coverageWithout", "UINT8" );
			final long[] min = TestSparkShearFusion.boundingBox( container, "min" ), max = TestSparkShearFusion.boundingBox( container, "max" );
			final long[] dimensions = new FinalInterval( min, max ).dimensionsAsLongArray();

			StringBuilder output = new StringBuilder();
			assertEquals( 0, TestShearedViews.run( new SparkFusion(), output, "-o", container.getAbsolutePath(), "-s", "ZARR2", "--coverageMasks", "--blockScale", "1,1,1", "--localSparkBindAddress" ), output.toString() );

			final int[] without = coverage( container, dimensions );
			final float[] fusedWithout = reference( data, VIEWS, FusionType.AVG, min, max, null );

			MaskTestData.addMasks( data, dir, stored );

			final SpimData2 loaded = new XmlIoSpimData2().load( MaskTestData.xml( dir ).toUri() );

			container = container( dir, "coverageWith", "UINT8" );

			output = new StringBuilder();
			assertEquals( 0, TestShearedViews.run( new SparkFusion(), output, "-o", container.getAbsolutePath(), "-s", "ZARR2", "--coverageMasks", "--blockScale", "1,1,1", "--localSparkBindAddress" ), output.toString() );

			// no fusion type is involved
			assertFalse( output.toString().contains( "is used instead" ), output.toString() );

			final int[] with = coverage( container, dimensions );
			final float[] fusedWith = reference( loaded, VIEWS, FusionType.AVG, min, max, loaded.getViewMasks() );

			final boolean[] expectedWithout = covered( min, dimensions, null );
			final boolean[] expectedWith = covered( min, dimensions, MaskTestData.definitions( stored ) );

			int covered = 0, coveredWithout = 0, wrong = 0, wrongWithout = 0, fusedNotCovered = 0, coveredNotFused = 0;

			for ( int i = 0; i < with.length; ++i )
			{
				assertTrue( with[ i ] == 0 || with[ i ] == 255, name );

				if ( with[ i ] != 0 )
					++covered;

				if ( without[ i ] != 0 )
					++coveredWithout;

				if ( ( with[ i ] != 0 ) != expectedWith[ i ] )
					++wrong;

				if ( ( without[ i ] != 0 ) != expectedWithout[ i ] )
					++wrongWithout;

				// where the fusion has data the coverage is set, with and without masks
				if ( fusedWith[ i ] != 0 && with[ i ] == 0 || fusedWithout[ i ] != 0 && without[ i ] == 0 )
					++fusedNotCovered;

				if ( fusedWith[ i ] == 0 && with[ i ] != 0 )
					++coveredNotFused;

				// a mask only takes away
				assertTrue( with[ i ] == 0 || without[ i ] != 0, name );
			}

			System.out.println( name + ": " + with.length + " pixels, covered without masks " + coveredWithout + ", with masks " + covered + "; " + wrong + " differ from the definition (" +
					wrongWithout + " without masks), " + fusedNotCovered + " have fused data and no coverage, " + coveredNotFused + " are covered and have no fused data" );

			assertEquals( 0, wrongWithout, name + ": coverage without masks against the definition" );
			assertEquals( 0, wrong, name + ": coverage with masks against the definition" );
			assertEquals( 0, fusedNotCovered, name + ": pixels with fused data that are not covered" );
			assertTrue( covered < coveredWithout && covered > 0.5 * coveredWithout, name + ": " + covered + " of " + coveredWithout );
		}
	}

	/** the coverage a container holds (8 bit), copied */
	static int[] coverage( final File container, final long[] dimensions ) throws Exception
	{
		try ( N5Reader reader = URITools.instantiateN5Reader( StorageFormat.ZARR2, container.toURI() ) )
		{
			final RandomAccessibleInterval< UnsignedByteType > img = Views.hyperSlice( Views.hyperSlice( N5Utils.< UnsignedByteType >open( reader, "/0" ), 4, 0 ), 3, 0 );

			assertArrayEquals( dimensions, img.dimensionsAsLongArray() );

			final int[] values = new int[ ( int ) ( img.dimension( 0 ) * img.dimension( 1 ) * img.dimension( 2 ) ) ];
			final Cursor< UnsignedByteType > c = Views.flatIterable( img ).cursor();

			for ( int i = 0; i < values.length; ++i )
				values[ i ] = c.next().get();

			return values;
		}
	}

	/**
	 * A stored mask whose data is gone: the command says where it should be and computes nothing (every task would
	 * fail on it).
	 */
	@Test
	public void missingMaskData() throws Exception
	{
		final Path dir = tempDir.resolve( "missing" );
		final SpimData2 data = MaskTestData.dataset( dir, null );

		MaskTestData.addMasks( data, dir, true );

		final File container = container( dir, "missing", "FLOAT32" );
		final long[] dimensions = new FinalInterval( TestSparkShearFusion.boundingBox( container, "min" ), TestSparkShearFusion.boundingBox( container, "max" ) ).dimensionsAsLongArray();

		// the masks are deleted behind the back of the XML (a mask that was opened is looked for again at once)
		MaskStore.existenceCheckMillis = 0;

		try ( Stream< Path > files = Files.walk( dir.resolve( MaskStore.CONTAINER ) ) )
		{
			files.sorted( Comparator.reverseOrder() ).forEach( p -> p.toFile().delete() );
		}

		assertFalse( Files.exists( dir.resolve( MaskStore.CONTAINER ) ) );

		final StringBuilder output = new StringBuilder();
		TestShearedViews.run( new SparkFusion(), output, "-o", container.getAbsolutePath(), "-s", "ZARR2", "-f", "AVG", "--localSparkBindAddress" );

		assertTrue( output.toString().contains( "The mask of tpId=0 setupId=0 cannot be used: " ), output.toString() );
		assertTrue( output.toString().contains( "Nothing was computed or written." ), output.toString() );
		assertFalse( output.toString().contains( "numJobs" ), output.toString() );
		assertEquals( 0, withData( TestSparkShearFusion.fused( container, dimensions ) ) );
	}
}

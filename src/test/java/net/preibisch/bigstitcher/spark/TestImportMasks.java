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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import mpicbg.spim.data.sequence.ViewDescription;
import mpicbg.spim.data.sequence.ViewId;
import net.imglib2.Cursor;
import net.imglib2.FinalInterval;
import net.imglib2.img.Img;
import net.imglib2.img.array.ArrayImgs;
import net.imglib2.type.numeric.RealType;
import net.imglib2.type.numeric.integer.UnsignedByteType;
import net.preibisch.bigstitcher.spark.util.ViewUtil;
import net.preibisch.mvrecon.fiji.plugin.Import_Masks;
import net.preibisch.mvrecon.fiji.plugin.fusion.FusionGUI.FusionType;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.fiji.spimdata.XmlIoSpimData2;
import net.preibisch.mvrecon.fiji.spimdata.boundingbox.BoundingBox;
import net.preibisch.mvrecon.fiji.spimdata.masks.MaskStore;
import net.preibisch.mvrecon.fiji.spimdata.masks.MaskTools;
import net.preibisch.mvrecon.fiji.spimdata.masks.StoredMask.Plane;
import net.preibisch.mvrecon.fiji.spimdata.shear.Shear;
import net.preibisch.mvrecon.process.downsampling.DownsampleTools;
import net.preibisch.mvrecon.process.validregion.ValidRegion;
import net.preibisch.mvrecon.tests.MaskTestTools;

/**
 * {@code import-masks}: masks made elsewhere are imported for all selected views, per channel and per view, in 3D
 * and as a 2D projection, and the XML and {@code masks.zarr} the command leaves are what multiview-reconstruction's
 * own import ({@code Import_Masks}) leaves for the same input: the same definitions and assignments, the same section
 * of the XML, and the same valid pixels of every view. Boxes in the pixels of a view and in world coordinates (which
 * stay on the data when the view is registered again), listing and removing. And what the other commands do with a
 * dataset that has masks: {@code filter-views} and {@code resave} (with and without a shear) carry them, also to
 * another directory, where the stored masks are copied; {@code split-images} refuses.
 */
public class TestImportMasks
{
	@TempDir
	Path tempDir;

	@AfterEach
	public void resetStore()
	{
		MaskStore.existenceCheckMillis = 2000;
	}

	// two tiles of two channels: view setup = tile * 2 + channel
	static final List< ViewId > VIEWS = MaskTestTools.views( 0, 0, 0, 1, 0, 2, 0, 3 );

	/** one mask per channel, at the downsampling (2, 2, 1) */
	static final MaskTestData.Pixels[] CHANNEL_VOXELS = new MaskTestData.Pixels[] { MaskTestData.VOXELS_0, ( x, y, z ) -> z <= 12 && x + y > 6 };

	/** a projection along y: an XZ mask */
	static final MaskTestData.Pixels PROJECTION = ( x, y, z ) -> x >= 10 && z < 14;

	static SpimData2 load( final Path dir ) throws Exception
	{
		return new XmlIoSpimData2().load( MaskTestData.xml( dir ).toUri() );
	}

	/** the masks made elsewhere, in dir/outside */
	static Path writeOutsideMasks( final Path dir )
	{
		final Path outside = dir.resolve( "outside" );
		final long[] half = new long[] { MaskTestData.SIZE[ 0 ] / 2, MaskTestData.SIZE[ 1 ] / 2, MaskTestData.SIZE[ 2 ] };

		MaskTestData.writeOutside( outside.resolve( "all.zarr" ).toUri(), "", MaskTestData.image( MaskTestData.SIZE, MaskTestData.STORED_1 ) );

		for ( int c = 0; c < 2; ++c )
			MaskTestData.writeOutside( outside.resolve( "channel" + c + ".zarr" ).toUri(), "", MaskTestData.image( half, CHANNEL_VOXELS[ c ] ) );

		// per view: groups of one container; view setup s is valid from plane s on
		for ( final ViewId view : VIEWS )
			MaskTestData.writeOutside( outside.resolve( "views.zarr" ).toUri(), "tp" + view.getTimePointId() + "/setup" + view.getViewSetupId(),
					MaskTestData.image( MaskTestData.SIZE, ( x, y, z ) -> z >= view.getViewSetupId() ) );

		// 2D, the axes x and z
		final Img< UnsignedByteType > projection = ArrayImgs.unsignedBytes( MaskTestData.SIZE[ 0 ], MaskTestData.SIZE[ 2 ] );
		final Cursor< UnsignedByteType > c = projection.localizingCursor();

		while ( c.hasNext() )
		{
			c.fwd();
			c.get().set( PROJECTION.valid( c.getLongPosition( 0 ), 0, c.getLongPosition( 1 ) ) ? 255 : 0 );
		}

		MaskTestData.writeOutside( outside.resolve( "projection.zarr" ).toUri(), "", projection );

		// a mask of another size
		MaskTestData.writeOutside( outside.resolve( "wrongsize.zarr" ).toUri(), "", MaskTestData.image( new long[] { 41, 30, 16 }, MaskTestData.EVERYTHING ) );

		return outside;
	}

	/** the section of the masks in an XML */
	static String masksSection( final Path xml ) throws Exception
	{
		final String text = new String( Files.readAllBytes( xml ), StandardCharsets.UTF_8 );
		final int from = text.indexOf( "<ViewMasks>" ), to = text.indexOf( "</ViewMasks>" );

		return from < 0 ? null : text.substring( from, to );
	}

	/**
	 * The dataset of the command and the one of multiview-reconstruction's own import have the same masks: definitions,
	 * assignments, the section in the XML, the masks in {@code masks.zarr} with their levels, and the valid pixels of
	 * every view.
	 */
	static void assertSameMasks( final Path dir, final Path twinDir, final String name ) throws Exception
	{
		final SpimData2 data = load( dir ), twin = load( twinDir );

		assertEquals( twin.getViewMasks().getDefinitions(), data.getViewMasks().getDefinitions(), name );
		assertEquals( twin.getViewMasks().getAssignments(), data.getViewMasks().getAssignments(), name );
		assertEquals( masksSection( MaskTestData.xml( twinDir ) ), masksSection( MaskTestData.xml( dir ) ), name );
		assertEquals( MaskStore.get( twinDir.toUri() ).list(), MaskStore.get( dir.toUri() ).list(), name );

		data.getViewMasks().storedMasks().forEach( mask ->
			assertEquals( twin.getViewMasks().levels( mask ).numLevels(), data.getViewMasks().levels( mask ).numLevels(), name + ", levels of " + mask ) );

		for ( final ViewId view : VIEWS )
			assertArrayEquals( MaskTestData.validPixels( twin, view ), MaskTestData.validPixels( data, view ), name + ", valid pixels of view setup " + view.getViewSetupId() );
	}

	/**
	 * The valid region of the image a sheared dataset serves for a view (its canvas, shear 2 pixels per plane along x,
	 * as the detection opens it): raw pixel (x, y, z) lies at x + 2 z and is valid where the definition of its mask
	 * says; the padding is not valid.
	 */
	static void assertValidCanvas( final SpimData2 data, final ViewId view, final MaskTestData.Pixels rawDefinition, final String name )
	{
		final ViewDescription vd = data.getSequenceDescription().getViewDescription( view );
		final DownsampleTools.Opened opened = DownsampleTools.openAndDownsampleDetailed( data.getSequenceDescription().getImgLoader(), view, new long[] { 1, 1, 1 }, true );
		final ValidRegion valid = ValidRegion.of( vd, opened, data.getViewMasks() );
		final long[] canvas = new long[] { MaskTestData.SIZE[ 0 ] + 2 * ( MaskTestData.SIZE[ 2 ] - 1 ), MaskTestData.SIZE[ 1 ], MaskTestData.SIZE[ 2 ] };

		assertArrayEquals( canvas, new FinalInterval( opened.img ).dimensionsAsLongArray() );

		int wrong = 0, numValid = 0;

		for ( long z = 0; z < canvas[ 2 ]; ++z )
			for ( long y = 0; y < canvas[ 1 ]; ++y )
				for ( long x = 0; x < canvas[ 0 ]; ++x )
				{
					final long rawX = x - 2 * z;
					final boolean expected = rawX >= 0 && rawX < MaskTestData.SIZE[ 0 ] && rawDefinition.valid( rawX, y, z );

					if ( valid.isValid( new long[] { x, y, z } ) != expected )
						++wrong;

					if ( expected )
						++numValid;
				}

		assertEquals( 0, wrong, name + ": valid pixels of the canvas of view setup " + view.getViewSetupId() );
		assertTrue( numValid > 0, name );
	}

	static void assertValidPixels( final SpimData2 data, final ViewId view, final MaskTestData.Pixels expected, final String name )
	{
		final byte[] valid = MaskTestData.validPixels( data, view );

		if ( expected == null )
			assertNull( valid, name + ": view setup " + view.getViewSetupId() + " has a mask" );
		else
			assertArrayEquals( MaskTestData.validPixels( expected ), MaskTestData.binary( valid ), name + ": valid pixels of view setup " + view.getViewSetupId() );
	}

	/**
	 * One mask for all views, one per channel at a downsampling, one per view from the groups of a container, a 2D
	 * projection, a mask that lies in the dataset's {@code masks.zarr} already; what cannot be imported changes
	 * nothing. After every import the dataset is the one multiview-reconstruction's own import makes.
	 */
	@Test
	public void importedMasksAreThoseOfMultiviewReconstruction() throws Exception
	{
		final Path dir = tempDir.resolve( "command" ), twinDir = tempDir.resolve( "mvr" );

		MaskTestData.dataset( dir, 2, ( MaskTestData.Pixels[] ) null );
		final SpimData2 twin = MaskTestData.dataset( twinDir, 2, ( MaskTestData.Pixels[] ) null );

		final Path outside = writeOutsideMasks( tempDir );
		final String xml = MaskTestData.xml( dir ).toString();
		final Path twinXml = MaskTestData.xml( twinDir );

		assertNull( masksSection( MaskTestData.xml( dir ) ) );

		// 1. one mask for all views; a dry run changes nothing
		final byte[] before = Files.readAllBytes( MaskTestData.xml( dir ) );

		StringBuilder output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new ImportMasks(), output, "-x", xml, "-m", outside.resolve( "all.zarr" ).toString(), "--dryRun" ), output.toString() );
		assertTrue( output.toString().contains( "4 view(s): " + outside.resolve( "all.zarr" ) ) && output.toString().contains( "Dry run: nothing was copied or saved." ), output.toString() );
		assertArrayEquals( before, Files.readAllBytes( MaskTestData.xml( dir ) ) );
		assertFalse( Files.exists( dir.resolve( MaskStore.CONTAINER ) ) );

		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new ImportMasks(), output, "-x", xml, "-m", outside.resolve( "all.zarr" ).toString() ), output.toString() );
		assertTrue( output.toString().contains( "Imported 1 mask(s) for 4 view(s)." ) && output.toString().contains( "Mask of 4 view(s): stored mask 'all' (3D, downsampling [1, 1, 1])" ), output.toString() );

		assertTrue( Import_Masks.importMasks( twin, VIEWS, outside.resolve( "all.zarr" ).toString(), 0, null, new long[] { 1, 1, 1 } ) );
		assertTrue( new XmlIoSpimData2().save( twin, twinXml.toUri() ) );

		assertSameMasks( dir, twinDir, "one mask for all" );

		for ( final ViewId view : VIEWS )
			assertValidPixels( load( dir ), view, MaskTestData.STORED_1, "one mask for all" );

		// the image pyramid of the views has the level (2,2,1): so has the mask
		assertEquals( 2, load( dir ).getViewMasks().levels( load( dir ).getViewMasks().get( VIEWS.get( 0 ) ).stored() ).numLevels() );

		// 2. one mask per channel, at the downsampling (2,2,1); it replaces the stored mask of the views
		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new ImportMasks(), output, "-x", xml, "-m", outside.resolve( "channel{c}.zarr" ).toString(), "--maskDownsampling", "2,2,1" ), output.toString() );
		assertTrue( output.toString().contains( "(PER_CHANNEL, " ) && output.toString().contains( "Imported 2 mask(s) for 4 view(s)." ), output.toString() );

		assertTrue( Import_Masks.importMasks( twin, VIEWS, outside.resolve( "channel{c}.zarr" ).toString(), 1, null, new long[] { 2, 2, 1 } ) );
		assertTrue( new XmlIoSpimData2().save( twin, twinXml.toUri() ) );

		assertSameMasks( dir, twinDir, "one mask per channel" );

		for ( final ViewId view : VIEWS )
		{
			final MaskTestData.Pixels voxels = CHANNEL_VOXELS[ view.getViewSetupId() % 2 ];

			assertValidPixels( load( dir ), view, ( x, y, z ) -> voxels.valid( x / 2, y / 2, z ), "one mask per channel" );
		}

		// 3. a path that does not fit the assignment, a mask that does not fit the views, a 2D mask without its plane,
		// nonsense: an error, and nothing is changed
		final byte[] perChannel = Files.readAllBytes( MaskTestData.xml( dir ) );
		final List< String > stored = MaskStore.get( dir.toUri() ).list();

		for ( final String[] wrong : new String[][] {
				{ "-m", outside.resolve( "channel{c}.zarr" ).toString(), "--assign", "ALL" },
				{ "-m", outside.resolve( "all.zarr" ).toString(), "--assign", "PER_CHANNEL" },
				{ "-m", outside.resolve( "wrongsize.zarr" ).toString() },
				{ "-m", outside.resolve( "projection.zarr" ).toString() },
				{ "-m", outside.resolve( "nothing.zarr" ).toString() },
				{ "-m", outside.resolve( "all.zarr" ).toString(), "--maskDownsampling", "2,2" },
				{ "--addBox", "1,2,3,4,5" },
				{ "--addBox", "5,0,0,4,9,9" },
				{ "--subtractBox", "inf,0,0,inf,9,9" },
				{ "--addWorldBox", "no such bounding box" } } )
		{
			final String[] args = Arrays.copyOf( new String[] { "-x", xml }, 2 + wrong.length );
			System.arraycopy( wrong, 0, args, 2, wrong.length );

			output = new StringBuilder();
			assertNotEquals( 0, TestShearedViews.run( new ImportMasks(), output, args ), Arrays.toString( wrong ) );
			assertArrayEquals( perChannel, Files.readAllBytes( MaskTestData.xml( dir ) ), Arrays.toString( wrong ) );
			assertEquals( stored, MaskStore.get( dir.toUri() ).list(), Arrays.toString( wrong ) );
		}

		output = new StringBuilder();
		TestShearedViews.run( new ImportMasks(), output, "-x", xml, "-m", outside.resolve( "wrongsize.zarr" ).toString() );
		assertTrue( output.toString().contains( "Could not import the mask(s): " ) && output.toString().contains( "That does not fit the stored image of the view" ) && output.toString().contains( "The XML was not changed." ), output.toString() );

		// 4. one mask per view, from the groups of a container, for two of the views; the others keep theirs
		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new ImportMasks(), output, "-x", xml, "-m", outside.resolve( "views.zarr" ) + "/tp{t}/setup{s}", "-vi", "0,1", "-vi", "0,3" ), output.toString() );
		assertTrue( output.toString().contains( "(PER_VIEW, " ) && output.toString().contains( "Imported 2 mask(s) for 2 view(s)." ), output.toString() );

		assertEquals( 2, MaskTools.importMasks( twin, MaskTestTools.views( 0, 1, 0, 3 ), outside.resolve( "views.zarr" ) + "/tp{t}/setup{s}", null, null ).size() );
		assertTrue( new XmlIoSpimData2().save( twin, twinXml.toUri() ) );

		assertSameMasks( dir, twinDir, "one mask per view" );
		assertValidPixels( load( dir ), VIEWS.get( 1 ), ( x, y, z ) -> z >= 1, "one mask per view" );
		assertValidPixels( load( dir ), VIEWS.get( 3 ), ( x, y, z ) -> z >= 3, "one mask per view" );
		assertValidPixels( load( dir ), VIEWS.get( 0 ), ( x, y, z ) -> CHANNEL_VOXELS[ 0 ].valid( x / 2, y / 2, z ), "one mask per view" );

		// 5. a 2D mask with its plane: constant along y
		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new ImportMasks(), output, "-x", xml, "-m", outside.resolve( "projection.zarr" ).toString(), "--maskPlane", "XZ", "-vi", "0,2" ), output.toString() );

		assertTrue( Import_Masks.importMasks( twin, MaskTestTools.views( 0, 2 ), outside.resolve( "projection.zarr" ).toString(), 0, Plane.XZ, null ) );
		assertTrue( new XmlIoSpimData2().save( twin, twinXml.toUri() ) );

		assertSameMasks( dir, twinDir, "2D mask" );
		assertValidPixels( load( dir ), VIEWS.get( 2 ), PROJECTION, "2D mask" );
		assertEquals( Plane.XZ, load( dir ).getViewMasks().get( VIEWS.get( 2 ) ).stored().plane() );

		// 6. a mask that lies in the dataset's masks.zarr already and was written by this software: assigned, not copied
		final List< String > masksBefore = MaskStore.get( dir.toUri() ).list();

		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new ImportMasks(), output, "-x", xml, "-m", dir.resolve( MaskStore.CONTAINER ).resolve( "all" ).toString(), "-vi", "0,0" ), output.toString() );
		assertTrue( output.toString().contains( "it was assigned to 1 view(s) without copying it" ), output.toString() );
		assertEquals( masksBefore, MaskStore.get( dir.toUri() ).list() );
		assertValidPixels( load( dir ), VIEWS.get( 0 ), MaskTestData.STORED_1, "a mask of the store" );

		// the masks that were replaced are still in masks.zarr: nothing is deleted implicitly
		assertTrue( masksBefore.containsAll( Arrays.asList( "all", "channel0", "channel1", "setup1", "setup3", "projection" ) ), masksBefore.toString() );
	}

	/**
	 * Boxes in the pixels of a view (with open bounds), boxes in world coordinates (numbers, or a bounding box of the
	 * project) that stay on the data when the view is moved, on top of a stored mask; listing, removing the boxes and
	 * removing the masks.
	 */
	@Test
	public void boxesWorldBoxesListAndRemove() throws Exception
	{
		final Path dir = tempDir.resolve( "boxes" );
		final SpimData2 data = MaskTestData.dataset( dir, null );
		final String xml = MaskTestData.xml( dir ).toString();

		// a bounding box of the project: in the world the second tile lies 44 pixels further along x
		data.getBoundingBoxes().addBoundingBox( new BoundingBox( "debris", new int[] { 44 + 5, 20, 4 }, new int[] { 44 + 20, 35, 9 } ) );
		assertTrue( new XmlIoSpimData2().save( data, MaskTestData.xml( dir ).toUri() ) );

		// the boxes of the first tile, in its pixels: the planes 2 - 13 without a box that is open along z
		StringBuilder output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new ImportMasks(), output, "-x", xml, "-vi", "0,0", "--addBox", "*,*,2,*,*,13", "--subtractBox", "30,8,-inf,50,25,inf" ), output.toString() );
		assertTrue( output.toString().contains( "Mask of 1 view(s): " ), output.toString() );

		assertValidPixels( load( dir ), MaskTestData.TILE0, MaskTestData.BOXES_0, "boxes" );
		assertValidPixels( load( dir ), MaskTestData.TILE1, null, "boxes" );

		// what multiview-reconstruction makes of the same boxes
		final SpimData2 twin = MaskTestData.dataset( tempDir.resolve( "boxesTwin" ), null );
		MaskTestData.addMasks( twin, tempDir.resolve( "boxesTwin" ), false );
		assertEquals( twin.getViewMasks().get( MaskTestData.TILE0 ), load( dir ).getViewMasks().get( MaskTestData.TILE0 ) );

		// the box of the second tile, in world coordinates, by the name of the bounding box
		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new ImportMasks(), output, "-x", xml, "-vi", "0,1", "--subtractWorldBox", "debris" ), output.toString() );
		assertTrue( output.toString().contains( "world coordinates, frozen with the current registration of each view" ), output.toString() );

		assertValidPixels( load( dir ), MaskTestData.TILE1, MaskTestData.BOXES_1, "world box" );
		assertTrue( load( dir ).getViewMasks().get( MaskTestData.TILE1 ).boxes().boxes().get( 0 ).hasTransform() );

		// the view is moved: the box stays on its pixels
		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new ApplyTransformation(), output, "-x", xml, "-vi", "0,1", "--translate", "17,-3,5" ), output.toString() );
		assertValidPixels( load( dir ), MaskTestData.TILE1, MaskTestData.BOXES_1, "world box, view moved" );

		// the same box as numbers, now where the view was: it is frozen with the registration of the moment and holds other pixels
		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new ImportMasks(), output, "-x", xml, "-vi", "0,1", "--removeBoxes", "--subtractWorldBox", "49,20,4,64,35,9" ), output.toString() );
		assertTrue( output.toString().contains( "Removed the boxes of 1 of the 1 selected view(s)" ), output.toString() );
		assertValidPixels( load( dir ), MaskTestData.TILE1, ( x, y, z ) -> !( x >= 5 - 17 && x <= 20 - 17 && y >= 20 + 3 && y <= 35 + 3 && z >= 4 - 5 && z <= 9 - 5 ), "world box after the move" );

		// boxes on top of a stored mask: stored AND boxes
		final Path outside = tempDir.resolve( "outside" );
		MaskTestData.writeOutside( outside.resolve( "tissue.zarr" ).toUri(), "", MaskTestData.image( MaskTestData.SIZE, MaskTestData.STORED_1 ) );

		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new ImportMasks(), output, "-x", xml, "-vi", "0,0", "-m", outside.resolve( "tissue.zarr" ).toString() ), output.toString() );
		assertValidPixels( load( dir ), MaskTestData.TILE0, ( x, y, z ) -> MaskTestData.STORED_1.valid( x, y, z ) && MaskTestData.BOXES_0.valid( x, y, z ), "stored mask and boxes" );

		// without anything to do: the masks are listed, nothing is saved
		final byte[] before = Files.readAllBytes( MaskTestData.xml( dir ) );

		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new ImportMasks(), output, "-x", xml ), output.toString() );
		assertEquals( 2, TestSparkShearFusion.count( output.toString(), "Mask of 1 view(s): " ), output.toString() );
		assertTrue( output.toString().contains( "stored mask 'tissue' (3D, downsampling [1, 1, 1])" ) && output.toString().contains( "Nothing to do" ), output.toString() );
		assertArrayEquals( before, Files.readAllBytes( MaskTestData.xml( dir ) ) );

		// the boxes of the first tile are removed: its stored mask stays
		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new ImportMasks(), output, "-x", xml, "-vi", "0,0", "--removeBoxes" ), output.toString() );
		assertValidPixels( load( dir ), MaskTestData.TILE0, MaskTestData.STORED_1, "boxes removed" );

		// a dry run of removing changes nothing
		final byte[] withMasks = Files.readAllBytes( MaskTestData.xml( dir ) );

		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new ImportMasks(), output, "-x", xml, "--remove", "--dryRun" ), output.toString() );
		assertArrayEquals( withMasks, Files.readAllBytes( MaskTestData.xml( dir ) ) );

		// all masks are removed: the XML has no section for masks, the data of the stored mask stays
		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new ImportMasks(), output, "-x", xml, "--remove" ), output.toString() );
		assertTrue( output.toString().contains( "Removed the masks of 2 of the 2 selected view(s)" ) && output.toString().contains( "None of the 2 selected view(s) has a mask." ), output.toString() );

		assertTrue( load( dir ).getViewMasks().isEmpty() );
		assertNull( masksSection( MaskTestData.xml( dir ) ) );
		assertEquals( Arrays.asList( "tissue" ), MaskStore.get( dir.toUri() ).list() );

		// the parsing of boxes
		assertArrayEquals( new double[] { Double.NEGATIVE_INFINITY, -2.5, 3 }, ImportMasks.parseBounds( "*,-2.5,3,inf,7,15", "--addBox", true ), 0.0 );
		assertArrayEquals( new double[] { Double.POSITIVE_INFINITY, 7, 15 }, ImportMasks.parseBounds( "*,-2.5,3,inf,7,15", "--addBox", false ), 0.0 );
		assertArrayEquals( new double[] { Double.NEGATIVE_INFINITY, Double.NEGATIVE_INFINITY, 0 }, ImportMasks.parseBounds( "-inf, -Infinity, 0, Infinity, *, 0", "--addBox", true ), 0.0 );
		assertThrows( IllegalArgumentException.class, () -> ImportMasks.parseBounds( "0,0,0,1,x,1", "--addBox", true ) );
		assertThrows( IllegalArgumentException.class, () -> ImportMasks.parseBounds( "0,0,0,-inf,1,1", "--addBox", true ) );
		assertEquals( ImportMasks.Assign.ALL, ImportMasks.assignment( "/data/tissue.zarr" ) );
		assertEquals( ImportMasks.Assign.PER_CHANNEL, ImportMasks.assignment( "/data/tissue_ch{cc}.zarr" ) );
		assertEquals( ImportMasks.Assign.PER_VIEW, ImportMasks.assignment( "/data/all.zarr/tp{t}/setup{s}" ) );
		assertEquals( ImportMasks.Assign.PER_VIEW, ImportMasks.assignment( "/data/tile{x}_ch{c}.zarr" ) );
		assertArrayEquals( new long[] { 4, 4, 1 }, ImportMasks.parseDownsampling( "4, 4,1" ) );
	}

	/**
	 * A dataset whose views have stored masks and a box: {@code filter-views} keeps the masks of the views it keeps,
	 * and when the XML is written into another directory the stored masks those views use are copied there, so that
	 * the new XML finds them; {@code resave} carries the masks, to another directory as well, and so does a resave
	 * that makes the views sheared (the masks stay on the raw stacks); {@code split-images} refuses the dataset.
	 */
	@Test
	public void filterViewsAndResaveCarryMasksSplitImagesRefuses() throws Exception
	{
		final Path dir = tempDir.resolve( "masked" );
		final SpimData2 data = TestSparkMaskedDetection.maskedDataset( dir, true );
		final String xml = MaskTestData.xml( dir ).toString();

		final MaskTestData.Pixels tile0 = MaskTestData.STORED_0;
		final MaskTestData.Pixels tile1 = ( x, y, z ) -> MaskTestData.STORED_1.valid( x, y, z ) && !( x >= 32 && y >= 32 );

		assertValidPixels( data, MaskTestData.TILE0, tile0, "the dataset" );
		assertValidPixels( data, MaskTestData.TILE1, tile1, "the dataset" );

		//
		// filter-views
		//

		// in the directory of the dataset: the masks of the view that is kept, nothing is copied
		StringBuilder output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new Filter_Views(), output, "-x", xml, "-xo", dir.resolve( "first.xml" ).toString(), "--views", "0" ), output.toString() );

		SpimData2 kept = new XmlIoSpimData2().load( dir.resolve( "first.xml" ).toUri() );

		assertEquals( 1, kept.getSequenceDescription().getViewSetups().size() );
		assertEquals( 1, kept.getViewMasks().getAssignments().size() );
		assertEquals( data.getViewMasks().get( MaskTestData.TILE0 ), kept.getViewMasks().get( MaskTestData.TILE0 ) );
		assertValidPixels( kept, MaskTestData.TILE0, tile0, "filter-views" );

		// into another directory: the stored mask of the view that is kept is copied, the other one is not
		final Path other = tempDir.resolve( "elsewhere" );

		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new Filter_Views(), output, "-x", xml, "-xo", other.resolve( "second.xml" ).toString(), "--views", "1" ), output.toString() );

		assertEquals( Arrays.asList( "tile1" ), MaskStore.get( other.toUri() ).list() );
		assertEquals( Arrays.asList( "tile0", "tile1" ), MaskStore.get( dir.toUri() ).list() );

		kept = new XmlIoSpimData2().load( other.resolve( "second.xml" ).toUri() );

		assertEquals( data.getViewMasks().get( MaskTestData.TILE1 ), kept.getViewMasks().get( MaskTestData.TILE1 ) );
		assertFalse( kept.getViewMasks().hasMask( MaskTestData.TILE0 ) );
		assertEquals( other.toAbsolutePath().normalize(), Paths.get( kept.getViewMasks().getLocation() ).toAbsolutePath().normalize() );
		assertValidPixels( kept, MaskTestData.TILE1, tile1, "filter-views, XML elsewhere" );

		// the image of the view is still found from there, and a command works with the mask of the new XML
		assertEquals( MaskTestData.beads().value( 1, 0, 3, 4, 5 ), ( ( RealType< ? > ) kept.getSequenceDescription().getImgLoader().getSetupImgLoader( 1 ).getImage( 0 ).getAt( 3, 4, 5 ) ).getRealDouble(), 0.0 );
		assertNull( ViewUtil.missingMaskData( kept, Arrays.asList( MaskTestData.TILE1 ) ) );

		//
		// resave: to another directory, without a shear
		//
		final Path resaved = tempDir.resolve( "resaved" );

		assertEquals( 0, TestSparkResaveShear.run( Arrays.asList( "-x", xml, "-xo", resaved.resolve( "dataset.xml" ).toString(), "-o", resaved.resolve( "dataset.n5" ).toString(),
				"-s", "N5", "-c", "Gzip", "--blockSize", "32,32,8", "--blockScale", "2,2,1", "-ds", "1,1,1;2,2,1", "--localSparkBindAddress" ) ) );

		SpimData2 result = new XmlIoSpimData2().load( resaved.resolve( "dataset.xml" ).toUri() );

		assertEquals( data.getViewMasks().getDefinitions(), result.getViewMasks().getDefinitions() );
		assertEquals( data.getViewMasks().getAssignments(), result.getViewMasks().getAssignments() );
		assertEquals( Arrays.asList( "tile0", "tile1" ), MaskStore.get( resaved.toUri() ).list() );
		assertValidPixels( result, MaskTestData.TILE0, tile0, "resave" );
		assertValidPixels( result, MaskTestData.TILE1, tile1, "resave" );

		//
		// resave with a shear (2 pixels per plane along x): the masks stay on the raw stacks
		//
		final Path sheared = tempDir.resolve( "sheared" );

		assertEquals( 0, TestSparkResaveShear.run( Arrays.asList( "-x", xml, "-xo", sheared.resolve( "dataset.xml" ).toString(), "-o", sheared.resolve( "dataset.n5" ).toString(),
				"-s", "N5", "-c", "Gzip", "--blockSize", "32,32,8", "--blockScale", "2,2,1", "-ds", "1,1,1;2,2,1", "--shearX", "2", "--localSparkBindAddress" ) ) );

		result = new XmlIoSpimData2().load( sheared.resolve( "dataset.xml" ).toUri() );

		assertNotNull( Shear.of( result.getSequenceDescription().getViewSetups().get( 0 ) ) );
		assertEquals( data.getViewMasks().getDefinitions(), result.getViewMasks().getDefinitions() );
		assertEquals( data.getViewMasks().getAssignments(), result.getViewMasks().getAssignments() );
		assertEquals( Arrays.asList( "tile0", "tile1" ), MaskStore.get( sheared.toUri() ).list() );

		// the valid region of the image the dataset serves (the canvas): raw pixel (x, y, z) lies at x + 2 z, and is
		// valid where its mask says; the padding is not valid
		assertValidCanvas( result, MaskTestData.TILE0, tile0, "resave with a shear" );
		assertValidCanvas( result, MaskTestData.TILE1, tile1, "resave with a shear" );

		// import-masks on the sheared dataset: a box in the pixels of the view is a box of its raw stack, and a box in world
		// coordinates is frozen with the registration of the sheared view (raw pixel (x, y, z) of the first tile lies at
		// (x + 2 z, y, z) in the world: the box is slanted in the raw stack)
		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new ImportMasks(), output, "-x", sheared.resolve( "dataset.xml" ).toString(), "-vi", "0,0", "--subtractBox", "0,0,*,9,*,*", "--subtractWorldBox", "20,5,3,45,30,10" ), output.toString() );

		result = new XmlIoSpimData2().load( sheared.resolve( "dataset.xml" ).toUri() );

		assertValidCanvas( result, MaskTestData.TILE0, ( x, y, z ) -> tile0.valid( x, y, z ) && x > 9 && !( x + 2 * z >= 20 && x + 2 * z <= 45 && y >= 5 && y <= 30 && z >= 3 && z <= 10 ), "import-masks on a sheared view" );
		assertValidCanvas( result, MaskTestData.TILE1, tile1, "import-masks on a sheared view, the other view" );

		// fusion of the sheared views with these masks (stored masks, a box, a box with an affine): the volume of
		// multiview-reconstruction's fusion with the masks, pixel for pixel, and not the one without them
		final File container = TestSparkMaskedFusion.container( sheared, "fused", "FLOAT32" );
		final long[] min = TestSparkShearFusion.boundingBox( container, "min" ), max = TestSparkShearFusion.boundingBox( container, "max" );
		final List< ViewId > tiles = Arrays.asList( MaskTestData.TILE0, MaskTestData.TILE1 );

		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SparkFusion(), output, "-o", container.getAbsolutePath(), "-s", "ZARR2", "-f", "AVG", "--blockScale", "1,1,1", "--localSparkBindAddress" ), output.toString() );

		final float[] fused = TestSparkShearFusion.fused( container, new FinalInterval( min, max ).dimensionsAsLongArray() );
		final int differences = TestSparkMaskedFusion.differing( fused, TestSparkMaskedFusion.reference( result, tiles, FusionType.AVG, min, max, result.getViewMasks() ) );
		final int differencesWithout = TestSparkMaskedFusion.differing( fused, TestSparkMaskedFusion.reference( result, tiles, FusionType.AVG, min, max, null ) );

		System.out.println( "sheared views with masks: " + fused.length + " fused pixels, " + TestSparkMaskedFusion.withData( fused ) + " with data, " + differences + " differ from the fusion of multiview-reconstruction with the masks, " +
				differencesWithout + " from its fusion without them" );

		assertEquals( 0, differences, "sheared views with masks: pixels that differ from the fusion of multiview-reconstruction" );
		assertTrue( differencesWithout > 1000, "sheared views with masks: the masks change " + differencesWithout + " pixels" );

		//
		// commands that do not know masks say so: stitching (one view, so there is no pair to stitch)
		//
		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SparkPairwiseStitching(), output, "-x", xml, "-vi", "0,0", "--localSparkBindAddress" ), output.toString() );
		assertTrue( output.toString().contains( "WARNING: Pairwise stitching (stitching) does not use the masks of views yet: 1 of the 1 selected views have a mask (e.g. tpId=0 setupId=0), all of their pixels are used." ), output.toString() );

		assertNull( ViewUtil.masksNotUsed( MaskTestData.dataset( tempDir.resolve( "nomasks" ), null ), Arrays.asList( MaskTestData.TILE0, MaskTestData.TILE1 ), "Pairwise stitching (stitching)" ) );

		//
		// a split dataset gets no masks: what the mask of a part of a view is has not been defined
		//
		final Path splitWithoutMasks = tempDir.resolve( "nomasks" ).resolve( "split.xml" );

		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SplitDatasets(), output,
				"-x", MaskTestData.xml( tempDir.resolve( "nomasks" ) ).toString(), "-xo", splitWithoutMasks.toString(), "--splitMethod", "uniform", "-tis", "32,32,8", "-to", "8,8,2", "--disableOptimization", "-fip", "NONE", "--localSparkBindAddress" ), output.toString() );

		final byte[] splitBefore = Files.readAllBytes( splitWithoutMasks );

		output = new StringBuilder();
		assertNotEquals( 0, TestShearedViews.run( new ImportMasks(), output, "-x", splitWithoutMasks.toString(), "--addBox", "*,*,2,*,*,13" ) );
		assertTrue( output.toString().contains( "This is a split dataset (split-images): masks on split views are not supported yet. Nothing was changed." ), output.toString() );
		assertArrayEquals( splitBefore, Files.readAllBytes( splitWithoutMasks ) );

		//
		// split-images refuses the dataset, with the message of multiview-reconstruction, and writes nothing
		//
		final byte[] before = Files.readAllBytes( MaskTestData.xml( dir ) );
		final Path split = tempDir.resolve( "split.xml" );

		output = new StringBuilder();
		assertNotEquals( 0, TestShearedViews.run( new SplitDatasets(), output,
				"-x", xml, "-xo", split.toString(), "--splitMethod", "uniform", "-tis", "32,32,8", "-to", "8,8,2", "--disableOptimization", "-fip", "NONE", "--localSparkBindAddress" ) );

		assertTrue( output.toString().contains( "This dataset has masks (" ) && output.toString().contains( "Splitting views that have masks is not supported yet" ) && output.toString().contains( "Nothing was written." ), output.toString() );
		assertFalse( Files.exists( split ) );
		assertArrayEquals( before, Files.readAllBytes( MaskTestData.xml( dir ) ) );

		// the masks of the first dataset were never touched: its stored masks can be deleted without the copies noticing
		MaskStore.existenceCheckMillis = 0;

		try ( Stream< Path > files = Files.walk( dir.resolve( MaskStore.CONTAINER ) ) )
		{
			files.sorted( Comparator.reverseOrder() ).forEach( p -> p.toFile().delete() );
		}

		assertValidPixels( new XmlIoSpimData2().load( other.resolve( "second.xml" ).toUri() ), MaskTestData.TILE1, tile1, "filter-views, XML elsewhere, original masks gone" );
		assertValidPixels( new XmlIoSpimData2().load( resaved.resolve( "dataset.xml" ).toUri() ), MaskTestData.TILE0, tile0, "resave, original masks gone" );
		assertNotNull( ViewUtil.missingMaskData( new XmlIoSpimData2().load( MaskTestData.xml( dir ).toUri() ), Arrays.asList( MaskTestData.TILE0 ) ) );
	}
}

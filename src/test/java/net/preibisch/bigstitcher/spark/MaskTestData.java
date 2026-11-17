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

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

import org.janelia.saalfeldlab.n5.GzipCompression;
import org.janelia.saalfeldlab.n5.N5Writer;
import org.janelia.saalfeldlab.n5.imglib2.N5Utils;
import org.janelia.saalfeldlab.n5.universe.StorageFormat;

import mpicbg.spim.data.sequence.ViewDescription;
import mpicbg.spim.data.sequence.ViewId;
import net.imglib2.Cursor;
import net.imglib2.FinalInterval;
import net.imglib2.img.Img;
import net.imglib2.img.array.ArrayImgs;
import net.imglib2.type.numeric.integer.UnsignedByteType;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.fiji.spimdata.XmlIoSpimData2;
import net.preibisch.mvrecon.fiji.spimdata.masks.MaskBox;
import net.preibisch.mvrecon.fiji.spimdata.masks.MaskStore;
import net.preibisch.mvrecon.fiji.spimdata.masks.MaskTools;
import net.preibisch.mvrecon.fiji.spimdata.masks.StoredMask;
import net.preibisch.mvrecon.fiji.spimdata.masks.StoredMask.Plane;
import net.preibisch.mvrecon.process.validregion.BinaryMask;
import net.preibisch.mvrecon.process.validregion.ViewMaskRegion;
import net.preibisch.mvrecon.tests.MaskTestTools;
import util.URITools;

/**
 * Small datasets for the tests of per-view masks: two tiles side by side along x (64 x 40 x 16 pixels, 44 pixels
 * apart, so 20 pixels of overlap) on an N5 with the levels (1,1,1) and (2,2,1), as multiview-reconstruction's
 * {@code MaskTestTools} writes them, with an XML next to it; the masks of the two tiles as boxes or as stored masks;
 * and "poisoned" pixels: where the mask of a tile calls a pixel invalid the tile holds a value far above everything
 * else, so that any use of a masked pixel shows.
 */
public class MaskTestData
{
	/** which pixels of the stored image of a view are valid */
	public interface Pixels
	{
		boolean valid( long x, long y, long z );
	}

	public static final long[] SIZE = new long[] { 64, 40, 16 };

	/** by how many pixels along x two neighbouring tiles are apart */
	public static final long TILE_STEP = 44;

	public static final int[][] LEVELS = new int[][] { { 1, 1, 1 }, { 2, 2, 1 } };

	/** the value of the pixels that a mask calls invalid in a poisoned dataset */
	public static final int POISON = 60000;

	/** every pixel that is not poisoned is below this */
	public static final int MAX_VALUE = 2000;

	public static final ViewId TILE0 = new ViewId( 0, 0 );
	public static final ViewId TILE1 = new ViewId( 0, 1 );

	/** tile 0, boxes: the planes 2 - 13 without a box that lies half in the overlap with tile 1 */
	public static final Pixels BOXES_0 = ( x, y, z ) -> z >= 2 && z <= 13 && !( x >= 30 && x <= 50 && y >= 8 && y <= 25 );

	/** tile 1, boxes: everything but a box in the overlap with tile 0 */
	public static final Pixels BOXES_1 = ( x, y, z ) -> !( x >= 5 && x <= 20 && y >= 20 && y <= 35 && z >= 4 && z <= 9 );

	/** tile 0, stored at the downsampling (2, 2, 1): a voxel stands for 2 x 2 pixels */
	public static final Pixels VOXELS_0 = ( x, y, z ) -> z >= 2 && !( x >= 15 && x <= 25 && y >= 4 && y <= 12 ) && !( x == 7 && y == 15 && z == 8 );

	public static final Pixels STORED_0 = ( x, y, z ) -> VOXELS_0.valid( x / 2, y / 2, z );

	/** tile 1, stored at full resolution: everything but a ball in the overlap and single pixels */
	public static final Pixels STORED_1 = ( x, y, z ) ->
	{
		final double dx = ( x - 12 ) / 9.0, dy = ( y - 27 ) / 8.0, dz = ( z - 7 ) / 4.0;

		return dx * dx + dy * dy + dz * dz >= 1 && !( x == 40 && y == 10 && z == 3 ) && !( x == 2 && y == 5 && z == 12 );
	};

	public static final Pixels EVERYTHING = ( x, y, z ) -> true;

	/** the masks of the two tiles as boxes, and as stored masks */
	public static Pixels[] definitions( final boolean stored )
	{
		return stored ? new Pixels[] { STORED_0, STORED_1 } : new Pixels[] { BOXES_0, BOXES_1 };
	}

	/** a smooth image with structure, 200 ... 1100; the second tile is brighter by 300 */
	public static int value( final int setup, final long x, final long y, final long z )
	{
		return ( int ) Math.round( 500 + 300 * setup + 150 * Math.sin( 0.31 * x + 0.9 * setup ) + 100 * Math.cos( 0.23 * y ) + 50 * Math.sin( 0.7 * z ) );
	}

	/**
	 * The dataset of the two tiles in {@code dir} (dataset.xml, dataset.n5), without masks.
	 *
	 * @param dir the directory of the dataset
	 * @param poisoned which pixels of each tile hold their value; the others hold {@link #POISON}. {@code null} = all
	 * @return the dataset as loaded from its XML
	 */
	public static SpimData2 dataset( final Path dir, final Pixels[] poisoned ) throws Exception
	{
		return dataset( dir, 1, poisoned );
	}

	/**
	 * As {@link #dataset(Path, Pixels[])} with {@code numChannels} channels per tile (view setup = tile * numChannels
	 * + channel); the masks of a tile hold for all of its channels.
	 */
	public static SpimData2 dataset( final Path dir, final int numChannels, final Pixels[] poisoned ) throws Exception
	{
		return dataset( dir, numChannels, ( setup, tp, x, y, z ) -> poisoned == null || poisoned[ setup / numChannels ].valid( x, y, z ) ? value( setup, x, y, z ) : POISON );
	}

	/**
	 * The dataset of the two tiles with {@code numChannels} channels per tile and given pixel values.
	 *
	 * @param values the pixels of the views
	 * @return the dataset as loaded from its XML
	 */
	public static SpimData2 dataset( final Path dir, final int numChannels, final MaskTestTools.Values values ) throws Exception
	{
		final SpimData2 data = MaskTestTools.dataset( dir, SIZE, 1, numChannels, 2, LEVELS, TILE_STEP, values );

		assertTrue( new XmlIoSpimData2().save( data, xml( dir ).toUri() ) );

		return new XmlIoSpimData2().load( xml( dir ).toUri() );
	}

	/** the two tiles cut out of the ground truth of beads of {@link ShearTestData#beads} (200 ... 1200) */
	public static MaskTestTools.Values beads()
	{
		return ( setup, tp, x, y, z ) -> ( int ) Math.round( ShearTestData.beads( x + setup * TILE_STEP, y, z ) );
	}

	public static Path xml( final Path dir )
	{
		return dir.resolve( "dataset.xml" );
	}

	/** a mask image: 255 where the pixels are valid, 0 elsewhere */
	public static Img< UnsignedByteType > image( final long[] size, final Pixels pixels )
	{
		final Img< UnsignedByteType > img = ArrayImgs.unsignedBytes( size );
		final Cursor< UnsignedByteType > c = img.localizingCursor();

		while ( c.hasNext() )
		{
			c.fwd();
			c.get().set( pixels.valid( c.getLongPosition( 0 ), c.getLongPosition( 1 ), c.getLongPosition( 2 ) ) ? 255 : 0 );
		}

		return img;
	}

	/**
	 * Gives the two tiles of a dataset their masks with multiview-reconstruction's own code, as boxes
	 * ({@link #BOXES_0}, {@link #BOXES_1}) or as stored masks ({@link #STORED_0} at the downsampling (2, 2, 1),
	 * {@link #STORED_1}), and saves the XML.
	 */
	public static void addMasks( final SpimData2 data, final Path dir, final boolean stored ) throws Exception
	{
		final List< ViewId > view0 = Arrays.asList( TILE0 ), view1 = Arrays.asList( TILE1 );

		if ( stored )
		{
			final MaskStore store = data.getViewMasks().store();

			final StoredMask mask0 = new StoredMask( "tile0", Plane.XYZ, new long[] { 2, 2, 1 } );
			store.write( mask0, image( new long[] { SIZE[ 0 ] / 2, SIZE[ 1 ] / 2, SIZE[ 2 ] }, VOXELS_0 ), MaskTools.levelFactors( data, view0, mask0 ) );
			MaskTools.assign( data, view0, mask0 );

			final StoredMask mask1 = new StoredMask( "tile1", Plane.XYZ, null );
			store.write( mask1, image( SIZE, STORED_1 ), MaskTools.levelFactors( data, view1, mask1 ) );
			MaskTools.assign( data, view1, mask1 );
		}
		else
		{
			MaskTools.addBox( data, view0, MaskBox.range( 2, 2, 13, true ) );
			MaskTools.addBox( data, view0, new MaskBox( new double[] { 30, 8, Double.NEGATIVE_INFINITY }, new double[] { 50, 25, Double.POSITIVE_INFINITY }, false, null ) );
			MaskTools.addBox( data, view1, new MaskBox( new double[] { 5, 20, 4 }, new double[] { 20, 35, 9 }, false, null ) );
		}

		assertTrue( new XmlIoSpimData2().save( data, xml( dir ).toUri() ) );
	}

	/** writes a mask as an outside tool does: a Zarr v3 array (without OME-Zarr metadata) */
	public static void writeOutside( final URI container, final String group, final Img< UnsignedByteType > img )
	{
		try ( final N5Writer writer = URITools.instantiateN5Writer( StorageFormat.ZARR, container ) )
		{
			final int[] blockSize = new int[ img.numDimensions() ];
			Arrays.fill( blockSize, 16 );

			N5Utils.save( img, writer, group, blockSize, new GzipCompression() );
		}
	}

	/**
	 * The valid pixels of a view at full resolution as the masks of a dataset say (the mask of the view on the pixels
	 * of its image, {@code ViewMaskRegion.onLevel}), in flat order; {@code null} if the view has no mask.
	 */
	public static byte[] validPixels( final SpimData2 data, final ViewId view )
	{
		final ViewDescription vd = data.getSequenceDescription().getViewDescription( view );
		final long[] size = vd.getViewSetup().getSize().dimensionsAsLongArray();
		final BinaryMask mask = ViewMaskRegion.onLevel( data.getViewMasks(), view, vd.getViewSetup(), new double[] { 1, 1, 1 }, size );

		return mask == null ? null : mask.read( new FinalInterval( size ) );
	}

	/** the valid pixels of a definition on an image of the size {@link #SIZE}, in flat order (1 = valid) */
	public static byte[] validPixels( final Pixels pixels )
	{
		final byte[] valid = new byte[ ( int ) ( SIZE[ 0 ] * SIZE[ 1 ] * SIZE[ 2 ] ) ];

		int i = 0;

		for ( long z = 0; z < SIZE[ 2 ]; ++z )
			for ( long y = 0; y < SIZE[ 1 ]; ++y )
				for ( long x = 0; x < SIZE[ 0 ]; ++x )
					valid[ i++ ] = pixels.valid( x, y, z ) ? ( byte ) 1 : 0;

		return valid;
	}

	/** valid (1) or not (0), whatever the value of a valid pixel of a mask is */
	public static byte[] binary( final byte[] mask )
	{
		final byte[] binary = new byte[ mask.length ];

		for ( int i = 0; i < mask.length; ++i )
			binary[ i ] = mask[ i ] == 0 ? ( byte ) 0 : 1;

		return binary;
	}
}

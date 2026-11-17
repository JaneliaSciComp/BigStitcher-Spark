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

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.GzipCompression;
import org.janelia.saalfeldlab.n5.N5Writer;
import org.janelia.saalfeldlab.n5.imglib2.N5Utils;
import org.janelia.saalfeldlab.n5.universe.StorageFormat;

import bdv.img.n5.N5ImageLoader;
import mpicbg.spim.data.registration.ViewRegistration;
import mpicbg.spim.data.registration.ViewRegistrations;
import mpicbg.spim.data.registration.ViewTransformAffine;
import mpicbg.spim.data.sequence.Angle;
import mpicbg.spim.data.sequence.Channel;
import mpicbg.spim.data.sequence.FinalVoxelDimensions;
import mpicbg.spim.data.sequence.Illumination;
import mpicbg.spim.data.sequence.SequenceDescription;
import mpicbg.spim.data.sequence.Tile;
import mpicbg.spim.data.sequence.TimePoint;
import mpicbg.spim.data.sequence.TimePoints;
import mpicbg.spim.data.sequence.ViewId;
import mpicbg.spim.data.sequence.ViewSetup;
import net.imglib2.Cursor;
import net.imglib2.FinalDimensions;
import net.imglib2.img.array.ArrayImg;
import net.imglib2.img.array.ArrayImgs;
import net.imglib2.img.basictypeaccess.array.ShortArray;
import net.imglib2.realtransform.AffineTransform3D;
import net.imglib2.type.numeric.integer.UnsignedShortType;
import net.preibisch.mvrecon.fiji.datasetmanager.DatasetCreationUtils;
import net.preibisch.mvrecon.fiji.plugin.resave.ParametersResaveN5Api;
import net.preibisch.mvrecon.fiji.plugin.resave.Resave_N5Api;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.fiji.spimdata.XmlIoSpimData2;
import net.preibisch.mvrecon.fiji.spimdata.boundingbox.BoundingBoxes;
import net.preibisch.mvrecon.fiji.spimdata.intensityadjust.IntensityAdjustments;
import net.preibisch.mvrecon.fiji.spimdata.interestpoints.ViewInterestPoints;
import net.preibisch.mvrecon.fiji.spimdata.pointspreadfunctions.PointSpreadFunctions;
import net.preibisch.mvrecon.fiji.spimdata.stitchingresults.StitchingResults;
import util.URITools;

/**
 * Small synthetic datasets for the tests of sheared (stage-scanned) stacks: raw stacks as an N5 in BigDataViewer's
 * layout with an XML next to it (as the fixture of multiview-reconstruction's {@code TestShearResave}, which is not
 * public), and the sheared dataset multiview-reconstruction's resave makes of it.
 */
public class ShearTestData
{
	public static final String UNIT = "micrometer";

	/** the value of a raw pixel: it identifies the pixel and is never 0 (1 ... 32767) */
	public static int pixel( final int tp, final int setup, final long x, final long y, final long z )
	{
		long h = x * 73856093L ^ y * 19349663L ^ z * 83492791L ^ setup * 12582917L ^ tp * 786433L;
		h ^= ( h >>> 13 );

		return 1 + ( int ) Math.floorMod( h, 32767L );
	}

	/** the translation the views of a view setup have on top of their calibration */
	public static double[] translation( final int setup )
	{
		return new double[] { 7 * setup + 3, -4 * setup, 2.5 * setup };
	}

	/**
	 * An unsheared dataset on disk: raw stacks as an N5 in BigDataViewer's layout (one level), an XML next to it. Every
	 * view has its calibration and a translation.
	 *
	 * @param dir the directory of the dataset (dataset.xml, raw.n5)
	 * @param sizes the size of the stack of every view setup (one tile per view setup)
	 * @param voxels the voxel size of every view setup
	 * @param timepoints the timepoints
	 */
	public static SpimData2 rawDataset( final Path dir, final long[][] sizes, final double[][] voxels, final int[] timepoints ) throws Exception
	{
		Files.createDirectories( dir );

		final File n5File = dir.resolve( "raw.n5" ).toFile();
		final N5Writer n5 = URITools.instantiateN5Writer( StorageFormat.N5, n5File.toURI() );

		for ( int setup = 0; setup < sizes.length; ++setup )
		{
			n5.createGroup( "setup" + setup );
			n5.setAttribute( "setup" + setup, "downsamplingFactors", new double[][] { { 1, 1, 1 } } );
			n5.setAttribute( "setup" + setup, "dataType", DataType.UINT16 );

			for ( final int tp : timepoints )
			{
				final ArrayImg< UnsignedShortType, ShortArray > img = ArrayImgs.unsignedShorts( sizes[ setup ] );
				final Cursor< UnsignedShortType > c = img.localizingCursor();

				while ( c.hasNext() )
				{
					c.fwd();
					c.get().set( pixel( tp, setup, c.getLongPosition( 0 ), c.getLongPosition( 1 ), c.getLongPosition( 2 ) ) );
				}

				N5Utils.save( img, n5, "setup" + setup + "/timepoint" + tp + "/s0", new int[] { 64, 64, 16 }, new GzipCompression( 1 ) );
			}
		}

		n5.close();

		final ArrayList< ViewSetup > setups = new ArrayList<>();

		for ( int s = 0; s < sizes.length; ++s )
			setups.add( new ViewSetup( s, "setup " + s, new FinalDimensions( sizes[ s ] ), new FinalVoxelDimensions( UNIT, voxels[ s ] ), new Tile( s ), new Channel( 0 ), new Angle( 0 ), new Illumination( 0 ) ) );

		final ArrayList< TimePoint > tps = new ArrayList<>();
		for ( final int tp : timepoints )
			tps.add( new TimePoint( tp ) );

		final SequenceDescription seq = new SequenceDescription( new TimePoints( tps ), setups );
		seq.setImgLoader( new N5ImageLoader( n5File.toURI(), seq ) );

		double minResolution = Double.MAX_VALUE;

		for ( final double[] v : voxels )
			for ( final double d : v )
				minResolution = Math.min( minResolution, d );

		final ViewRegistrations registrations = DatasetCreationUtils.createViewRegistrations( seq.getViewDescriptions(), minResolution );

		for ( final ViewRegistration r : registrations.getViewRegistrations().values() )
		{
			final AffineTransform3D m = new AffineTransform3D();
			m.translate( translation( r.getViewSetupId() ) );
			r.preconcatenateTransform( new ViewTransformAffine( "Translation", m ) );
		}

		final SpimData2 data = new SpimData2( dir.toUri(), seq, registrations, new ViewInterestPoints(), new BoundingBoxes(), new PointSpreadFunctions(), new StitchingResults(), new IntensityAdjustments() );

		assertTrue( new XmlIoSpimData2().save( data, dir.resolve( "dataset.xml" ).toUri() ) );

		return data;
	}

	/** all views of a dataset, sorted */
	public static List< ViewId > allViews( final SpimData2 data )
	{
		final ArrayList< ViewId > views = new ArrayList<>();

		for ( final ViewId v : data.getSequenceDescription().getViewDescriptions().keySet() )
			views.add( new ViewId( v.getTimePointId(), v.getViewSetupId() ) );

		Collections.sort( views );

		return views;
	}

	/**
	 * The parameters of a resave by multiview-reconstruction to dir/name.xml and dir/name.n5 (or .ome.zarr): blocks of
	 * 32x32x8, compute blocks of 2x2x1 blocks, gzip.
	 *
	 * @param factors the downsampling factors of the levels, null = proposed by the resave
	 */
	public static ParametersResaveN5Api resaveParameters( final Path dir, final String name, final StorageFormat format, final int[][] factors, final SpimData2 data )
	{
		final ParametersResaveN5Api p = new ParametersResaveN5Api();

		dir.toFile().mkdirs();

		p.xmlURI = dir.resolve( name + ".xml" ).toUri();
		p.n5URI = dir.resolve( name + ( format == StorageFormat.N5 ? ".n5" : ".ome.zarr" ) ).toUri();
		p.format = format;
		p.compression = new GzipCompression( 1 );
		p.subdivisions = new int[][] { { 32, 32, 8 } };
		p.blockSizeFactor = new int[] { 2, 2, 1 };
		p.numCellCreatorThreads = 2;
		p.useSharding = format == StorageFormat.ZARR;

		if ( factors != null )
		{
			final int[][] blockSizes = new int[ factors.length ][];
			Arrays.fill( blockSizes, new int[] { 32, 32, 8 } );

			p.subdivisions = blockSizes;
			p.resolutions = factors;
			p.proposedMipmaps = ParametersResaveN5Api.createProposedMipMaps( factors, blockSizes, data.getSequenceDescription().getViewSetupsOrdered().stream().map( vs -> vs.getId() ).collect( Collectors.toList() ) );
		}

		return p;
	}

	/**
	 * A sheared dataset on disk, made the way every dataset becomes sheared: a raw dataset in dir/raw
	 * ({@link #rawDataset}) resaved by multiview-reconstruction with the given shear to dir/sheared.xml and
	 * dir/sheared.n5 (levels proposed).
	 *
	 * @param shear view setup id to the nominal shear (sx, sy) in raw pixels per plane
	 * @return the sheared dataset, as loaded from its XML
	 */
	public static SpimData2 shearedDataset( final Path dir, final long[][] sizes, final double[][] voxels, final int[] timepoints, final Map< Integer, double[] > shear ) throws Exception
	{
		final SpimData2 raw = rawDataset( dir.resolve( "raw" ), sizes, voxels, timepoints );

		final ParametersResaveN5Api p = resaveParameters( dir, "sheared", StorageFormat.N5, null, raw );
		p.shear = shear;

		assertNotNull( Resave_N5Api.resaveN5( raw, allViews( raw ), p, true, dir.resolve( "raw" ).resolve( "dataset.xml" ).toUri() ), "the resave of multiview-reconstruction" );

		return new XmlIoSpimData2().load( p.xmlURI );
	}

	/** the XML of the sheared dataset of {@link #shearedDataset} */
	public static Path shearedXml( final Path dir )
	{
		return dir.resolve( "sheared.xml" );
	}
}

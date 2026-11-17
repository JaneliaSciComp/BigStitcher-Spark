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
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

import org.janelia.saalfeldlab.n5.N5Reader;
import org.janelia.saalfeldlab.n5.universe.StorageFormat;
import org.jdom2.Document;
import org.jdom2.input.SAXBuilder;
import org.jdom2.output.Format;
import org.jdom2.output.XMLOutputter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import bdv.ViewerSetupImgLoader;
import bdv.img.n5.N5ImageLoader;
import mpicbg.spim.data.registration.ViewRegistration;
import mpicbg.spim.data.registration.ViewTransform;
import mpicbg.spim.data.sequence.ViewId;
import mpicbg.spim.data.sequence.ViewSetup;
import net.imglib2.Cursor;
import net.imglib2.RandomAccessibleInterval;
import net.imglib2.type.numeric.integer.UnsignedShortType;
import net.imglib2.view.Views;
import net.preibisch.mvrecon.fiji.plugin.resave.ParametersResaveN5Api;
import net.preibisch.mvrecon.fiji.plugin.resave.Resave_N5Api;
import net.preibisch.mvrecon.fiji.plugin.resave.ShearPyramid;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.fiji.spimdata.XmlIoSpimData2;
import net.preibisch.mvrecon.fiji.spimdata.actionhistory.ActionRecord;
import net.preibisch.mvrecon.fiji.spimdata.actionhistory.ActionToSparkCli;
import net.preibisch.mvrecon.fiji.spimdata.actionhistory.XmlKeysActionHistory;
import net.preibisch.mvrecon.fiji.spimdata.imgloaders.AllenOMEZarrLoader;
import net.preibisch.mvrecon.fiji.spimdata.imgloaders.shear.ShearViewerImgLoader;
import net.preibisch.mvrecon.fiji.spimdata.interestpoints.CorrespondingInterestPoints;
import net.preibisch.mvrecon.fiji.spimdata.interestpoints.InterestPoint;
import net.preibisch.mvrecon.fiji.spimdata.interestpoints.InterestPoints;
import net.preibisch.mvrecon.fiji.spimdata.interestpoints.ViewInterestPointLists;
import net.preibisch.mvrecon.fiji.spimdata.shear.Shear;
import net.preibisch.mvrecon.fiji.spimdata.shear.ShearGeometry;
import net.preibisch.mvrecon.process.n5api.N5ApiTools;
import picocli.CommandLine;
import util.URITools;

/**
 * {@code resave} with a shear ({@link SparkResaveN5}, local Spark) on small synthetic raw datasets: the command
 * writes the same dataset as multiview-reconstruction's {@code Resave_N5Api.resaveN5} with the same parameters (the
 * XML, the levels and sizes of the raw stacks in the container, the canvases the new loader serves and the
 * registrations), called with the options multiview-reconstruction's action history renders for that resave
 * ({@code ActionToSparkCli}); it refuses levels that break the rule for sheared stacks and content of the views that
 * become sheared without {@code --dropExistingContent}; a second resave of the result writes the raw stacks again and
 * keeps the shear.
 */
public class TestSparkResaveShear
{
	@TempDir
	Path tempDir;

	// two sheared view setups with different shears (one in x with a new plane spacing, one negative in x and positive
	// in y) and an unsheared one, with different sizes and voxel sizes (the dataset of multiview-reconstruction's test)
	static final long[][] SIZES = new long[][] { { 96, 64, 20 }, { 80, 72, 16 }, { 64, 64, 12 } };
	static final double[][] VOXELS = new double[][] { { 0.1, 0.2, 0.5 }, { 0.2, 0.2, 0.6 }, { 0.2, 0.2, 0.6 } };
	static final int[] TIMEPOINTS = new int[] { 0, 1 };
	static final double[][] SHEARS = new double[][] { { 3.4, 0 }, { -2.3, 1.6 }, null };
	static final double PLANE_SPACING_0 = 0.4;

	// 3.4 / 8 = 0.425, 2.3 / 8 = 0.29: z may join at (8,8,2)
	static final int[][] FACTORS = new int[][] { { 1, 1, 1 }, { 2, 2, 1 }, { 4, 4, 1 }, { 8, 8, 2 } };

	static Map< Integer, double[] > shearMap()
	{
		final HashMap< Integer, double[] > shear = new HashMap<>();

		for ( int s = 0; s < SHEARS.length; ++s )
			if ( SHEARS[ s ] != null )
				shear.put( s, SHEARS[ s ] );

		return shear;
	}

	static int run( final List< String > args )
	{
		System.setProperty( "spark.master", "local[*]" );

		return new CommandLine( new SparkResaveN5() ).execute( args.toArray( new String[ 0 ] ) );
	}

	/** the arguments of a command line as a shell splits it (single quotes as {@code ActionToSparkCli} writes them) */
	static List< String > shellSplit( final String line )
	{
		final List< String > args = new ArrayList<>();
		StringBuilder arg = null;
		boolean quoted = false;

		for ( int i = 0; i < line.length(); ++i )
		{
			final char c = line.charAt( i );

			if ( quoted )
			{
				if ( c == '\'' )
					quoted = false;
				else
					arg.append( c );
			}
			else if ( c == '\'' )
			{
				quoted = true;
				if ( arg == null )
					arg = new StringBuilder();
			}
			else if ( c == '\\' && i + 1 < line.length() )
			{
				if ( arg == null )
					arg = new StringBuilder();
				arg.append( line.charAt( ++i ) );
			}
			else if ( Character.isWhitespace( c ) )
			{
				if ( arg != null )
					args.add( arg.toString() );
				arg = null;
			}
			else
			{
				if ( arg == null )
					arg = new StringBuilder();
				arg.append( c );
			}
		}

		if ( arg != null )
			args.add( arg.toString() );

		return args;
	}

	/**
	 * The arguments of BigStitcher-Spark's resave for a resave that multiview-reconstruction recorded, as its action
	 * history renders them, writing to another XML and container.
	 */
	static List< String > renderedArguments( final ActionRecord record, final Path xmlOut, final Path container )
	{
		final List< String > lines = ActionToSparkCli.render( record, null );
		assertEquals( 1, lines.size(), lines.toString() );

		final List< String > args = shellSplit( lines.get( 0 ) );
		assertEquals( "./resave", args.remove( 0 ) );

		// the same resave, to another place
		replaceValue( args, "-o", container.toString() );
		replaceValue( args, "-xo", xmlOut.toString() );
		args.add( "--localSparkBindAddress" );

		return args;
	}

	static void replaceValue( final List< String > args, final String option, final String value )
	{
		final int i = args.indexOf( option );

		if ( i < 0 )
		{
			args.add( option );
			args.add( value );
		}
		else
			args.set( i + 1, value );
	}

	/** the values of all occurrences of an option */
	static List< String > values( final List< String > args, final String option )
	{
		final List< String > values = new ArrayList<>();

		for ( int i = 0; i + 1 < args.size(); ++i )
			if ( args.get( i ).equals( option ) )
				values.add( args.get( i + 1 ) );

		return values;
	}

	static ActionRecord lastRecord( final SpimData2 data )
	{
		return data.getActionHistory().getRecords().get( data.getActionHistory().size() - 1 );
	}

	/** the XML of a dataset without its action history (which has time stamps and the locations) */
	static String xmlWithoutHistory( final URI xml ) throws Exception
	{
		final Document doc = new SAXBuilder().build( new File( xml ) );
		doc.getRootElement().removeChildren( XmlKeysActionHistory.ACTION_HISTORY_TAG );

		return new XMLOutputter( Format.getPrettyFormat() ).outputString( doc );
	}

	static ShearViewerImgLoader loader( final SpimData2 data )
	{
		assertTrue( data.getSequenceDescription().getImgLoader() instanceof ShearViewerImgLoader, data.getSequenceDescription().getImgLoader().getClass().getName() );

		return ( ShearViewerImgLoader ) data.getSequenceDescription().getImgLoader();
	}

	@SuppressWarnings( "unchecked" )
	static ViewerSetupImgLoader< UnsignedShortType, ? > canvasLoader( final SpimData2 data, final int setup )
	{
		return ( ViewerSetupImgLoader< UnsignedShortType, ? > ) loader( data ).getSetupImgLoader( setup );
	}

	/** the raw stacks in the container of a sheared dataset, below the loader that re-indexes them */
	@SuppressWarnings( "unchecked" )
	static ViewerSetupImgLoader< UnsignedShortType, ? > rawLoader( final SpimData2 data, final int setup )
	{
		return ( ViewerSetupImgLoader< UnsignedShortType, ? > ) loader( data ).getUnderlyingImgLoader().getSetupImgLoader( setup );
	}

	static void assertSameImage( final RandomAccessibleInterval< UnsignedShortType > expected, final RandomAccessibleInterval< UnsignedShortType > actual, final String what )
	{
		assertArrayEquals( expected.dimensionsAsLongArray(), actual.dimensionsAsLongArray(), what );

		final Cursor< UnsignedShortType > a = Views.flatIterable( expected ).cursor();
		final Cursor< UnsignedShortType > b = Views.flatIterable( actual ).cursor();

		while ( a.hasNext() )
			if ( a.next().get() != b.next().get() )
				assertEquals( a.get().get(), b.get().get(), what );
	}

	/**
	 * Two datasets are the same: the XML (without the action history), and through the loaders the levels, their
	 * transforms, and every pixel of every level of the raw stacks and of the canvases.
	 */
	static void assertSameDataset( final URI expectedXml, final URI actualXml, final int[] timepoints ) throws Exception
	{
		assertEquals( xmlWithoutHistory( expectedXml ), xmlWithoutHistory( actualXml ) );

		final SpimData2 expected = new XmlIoSpimData2().load( expectedXml );
		final SpimData2 actual = new XmlIoSpimData2().load( actualXml );

		assertEquals( loader( expected ).getUnderlyingImgLoader().getClass(), loader( actual ).getUnderlyingImgLoader().getClass() );

		for ( final ViewSetup vs : expected.getSequenceDescription().getViewSetupsOrdered() )
		{
			final int s = vs.getId();
			final String setup = "view setup " + s;

			for ( final boolean raw : new boolean[] { true, false } )
			{
				final ViewerSetupImgLoader< UnsignedShortType, ? > e = raw ? rawLoader( expected, s ) : canvasLoader( expected, s );
				final ViewerSetupImgLoader< UnsignedShortType, ? > a = raw ? rawLoader( actual, s ) : canvasLoader( actual, s );

				assertTrue( Arrays.deepEquals( e.getMipmapResolutions(), a.getMipmapResolutions() ), setup + ": " + Arrays.deepToString( a.getMipmapResolutions() ) );

				for ( int l = 0; l < e.numMipmapLevels(); ++l )
				{
					assertArrayEquals( e.getMipmapTransforms()[ l ].getRowPackedCopy(), a.getMipmapTransforms()[ l ].getRowPackedCopy(), 0, setup );

					for ( final int tp : timepoints )
						assertSameImage( e.getImage( tp, l ), a.getImage( tp, l ), setup + ", timepoint " + tp + ", level " + l + ( raw ? ", raw" : ", canvas" ) );
				}
			}
		}
	}

	/** what a sheared view setup must be, whoever wrote it */
	static void assertShearedSetup( final SpimData2 data, final int setup, final double[] shear, final long[] rawSize, final double[] voxel, final double[] calScale, final int[][] factors, final int[] timepoints )
	{
		final ViewSetup vs = data.getSequenceDescription().getViewSetups().get( setup );

		// the attribute: nominal shear and raw size
		final Shear attribute = Shear.of( vs );
		assertNotNull( attribute, "view setup " + setup + " has no shear" );
		assertEquals( shear[ 0 ], attribute.getShearX(), 0 );
		assertEquals( shear[ 1 ], attribute.getShearY(), 0 );
		assertArrayEquals( rawSize, attribute.getRawSize() );

		// the size of the view is the canvas of level 0: the raw stack with every plane shifted by whole pixels
		final long[] n = new long[] { ShearGeometry.roundHalfAwayFromZero( shear[ 0 ] ), ShearGeometry.roundHalfAwayFromZero( shear[ 1 ] ) };
		final long[] canvas = new long[] { rawSize[ 0 ] + Math.abs( n[ 0 ] ) * ( rawSize[ 2 ] - 1 ), rawSize[ 1 ] + Math.abs( n[ 1 ] ) * ( rawSize[ 2 ] - 1 ), rawSize[ 2 ] };
		assertArrayEquals( canvas, vs.getSize().dimensionsAsLongArray() );
		assertArrayEquals( voxel, vs.getVoxelSize().dimensionsAsDoubleArray(), 1e-12 );

		final long[] offset = new long[] { n[ 0 ] < 0 ? -n[ 0 ] * ( rawSize[ 2 ] - 1 ) : 0, n[ 1 ] < 0 ? -n[ 1 ] * ( rawSize[ 2 ] - 1 ) : 0 };

		for ( final int tp : timepoints )
		{
			// the registration: the kept translation, and the calibration rebuilt with the leftover shear, so that
			// raw pixel (x, y, z) lands at scaling * (x + sx * z, y + sy * z, z) + translation
			final ViewRegistration r = data.getViewRegistrations().getViewRegistration( new ViewId( tp, setup ) );
			final List< ViewTransform > list = r.getTransformList();
			assertEquals( 2, list.size() );
			assertEquals( "Translation", list.get( 0 ).getName() );
			assertEquals( "calibration", list.get( 1 ).getName() );
			assertEquals( calScale[ 0 ], list.get( 1 ).asAffine3D().get( 0, 0 ), 1e-12 );
			assertEquals( calScale[ 1 ], list.get( 1 ).asAffine3D().get( 1, 1 ), 1e-12 );
			assertEquals( calScale[ 2 ], list.get( 1 ).asAffine3D().get( 2, 2 ), 1e-12 );
			assertEquals( calScale[ 0 ] * ( shear[ 0 ] - n[ 0 ] ), list.get( 1 ).asAffine3D().get( 0, 2 ), 1e-12 );
			assertEquals( calScale[ 1 ] * ( shear[ 1 ] - n[ 1 ] ), list.get( 1 ).asAffine3D().get( 1, 2 ), 1e-12 );

			r.updateModel();

			final double[] t = ShearTestData.translation( setup );
			final RandomAccessibleInterval< UnsignedShortType > canvasImage = canvasLoader( data, setup ).getImage( tp, 0 );
			assertArrayEquals( canvas, canvasImage.dimensionsAsLongArray() );

			for ( final long[] p : new long[][] { { 0, 0, 0 }, { rawSize[ 0 ] - 1, rawSize[ 1 ] - 1, rawSize[ 2 ] - 1 }, { 17, 5, 9 }, { rawSize[ 0 ] - 7, rawSize[ 1 ] / 2, 3 } } )
			{
				final double[] world = new double[ 3 ];
				final double[] inCanvas = new double[] { p[ 0 ] + n[ 0 ] * p[ 2 ] + offset[ 0 ], p[ 1 ] + n[ 1 ] * p[ 2 ] + offset[ 1 ], p[ 2 ] };
				r.getModel().apply( inCanvas, world );

				assertEquals( calScale[ 0 ] * ( p[ 0 ] + shear[ 0 ] * p[ 2 ] ) + t[ 0 ], world[ 0 ], 1e-9 );
				assertEquals( calScale[ 1 ] * ( p[ 1 ] + shear[ 1 ] * p[ 2 ] ) + t[ 1 ], world[ 1 ], 1e-9 );
				assertEquals( calScale[ 2 ] * p[ 2 ] + t[ 2 ], world[ 2 ], 1e-9 );

				// the canvas holds the raw pixel there
				assertEquals( ShearTestData.pixel( tp, setup, p[ 0 ], p[ 1 ], p[ 2 ] ), canvasImage.getAt( ( long ) inCanvas[ 0 ], ( long ) inCanvas[ 1 ], ( long ) inCanvas[ 2 ] ).get() );
			}

			// the container holds the raw stack, nothing padded
			final RandomAccessibleInterval< UnsignedShortType > rawImage = rawLoader( data, setup ).getImage( tp, 0 );
			assertArrayEquals( rawSize, rawImage.dimensionsAsLongArray() );

			final Cursor< UnsignedShortType > c = Views.iterable( rawImage ).localizingCursor();

			while ( c.hasNext() )
				if ( c.next().get() != ShearTestData.pixel( tp, setup, c.getLongPosition( 0 ), c.getLongPosition( 1 ), c.getLongPosition( 2 ) ) )
					assertEquals( ShearTestData.pixel( tp, setup, c.getLongPosition( 0 ), c.getLongPosition( 1 ), c.getLongPosition( 2 ) ), c.get().get() );
		}

		// the levels on disk
		final double[][] resolutions = rawLoader( data, setup ).getMipmapResolutions();
		assertEquals( factors.length, resolutions.length );

		for ( int l = 0; l < factors.length; ++l )
			assertArrayEquals( new double[] { factors[ l ][ 0 ], factors[ l ][ 1 ], factors[ l ][ 2 ] }, resolutions[ l ], 0 );
	}

	/** the scaling of the calibration of the views of a view setup: voxel size / smallest voxel size of the input */
	static double[] calScale( final double[] voxel, final double zVoxelAfter )
	{
		double min = Double.MAX_VALUE;

		for ( final double[] v : VOXELS )
			for ( final double d : v )
				min = Math.min( min, d );

		// the scaling of x and y is kept, that of z follows the plane spacing
		return new double[] { voxel[ 0 ] / min, voxel[ 1 ] / min, voxel[ 2 ] / min * ( zVoxelAfter / voxel[ 2 ] ) };
	}

	/**
	 * The mixed dataset resaved by multiview-reconstruction and by this command with the options the action history of
	 * the former renders: the same dataset. Then both results resaved again to the other format, without any shear
	 * option: the same dataset again, still sheared.
	 */
	void sameDatasetAsMultiviewReconstruction( final StorageFormat format ) throws Exception
	{
		final Path inDir = tempDir.resolve( "in" );
		final SpimData2 input = ShearTestData.rawDataset( inDir, SIZES, VOXELS, TIMEPOINTS );
		final URI inputXml = inDir.resolve( "dataset.xml" ).toUri();
		final byte[] inputXmlBytes = Files.readAllBytes( inDir.resolve( "dataset.xml" ) );

		// multiview-reconstruction
		final ParametersResaveN5Api p = ShearTestData.resaveParameters( tempDir.resolve( "mvr" ), "sheared", format, FACTORS, input );
		p.shear = shearMap();
		p.planeSpacing = Collections.singletonMap( 0, PLANE_SPACING_0 );

		final SpimData2 mvr = Resave_N5Api.resaveN5( input, ShearTestData.allViews( input ), p, true, inputXml );
		assertNotNull( mvr );

		// this command, with the options the action history of that resave renders
		final Path sparkDir = tempDir.resolve( "spark" );
		final Path sparkXml = sparkDir.resolve( "sheared.xml" );
		final Path sparkContainer = sparkDir.resolve( new File( p.n5URI ).getName() );

		final List< String > args = renderedArguments( lastRecord( mvr ), sparkXml, sparkContainer );

		assertEquals( Arrays.asList( "0=3.4", "1=-2.3" ), values( args, "--shearX" ), args.toString() );
		assertEquals( Arrays.asList( "1=1.6" ), values( args, "--shearY" ), args.toString() );
		assertEquals( Arrays.asList( "0=0.4" ), values( args, "--planeSpacing" ), args.toString() );
		assertEquals( Arrays.asList( "1,1,1;2,2,1;4,4,1;8,8,2" ), values( args, "-ds" ), args.toString() );
		assertEquals( Arrays.asList( format.toString() ), values( args, "-s" ), args.toString() );
		assertEquals( Arrays.asList( inputXml.toString() ), values( args, "-x" ), args.toString() );
		assertFalse( args.contains( "--dropExistingContent" ), args.toString() );

		assertEquals( 0, run( args ), args.toString() );

		// the input is as it was
		assertArrayEquals( inputXmlBytes, Files.readAllBytes( inDir.resolve( "dataset.xml" ) ) );

		// the same dataset as multiview-reconstruction's
		assertSameDataset( p.xmlURI, sparkXml.toUri(), TIMEPOINTS );

		// and what it must be
		final SpimData2 spark = new XmlIoSpimData2().load( sparkXml.toUri() );

		assertEquals( format == StorageFormat.N5 ? N5ImageLoader.class : AllenOMEZarrLoader.class, loader( spark ).getUnderlyingImgLoader().getClass() );
		assertShearedSetup( spark, 0, SHEARS[ 0 ], SIZES[ 0 ], new double[] { 0.1, 0.2, PLANE_SPACING_0 }, calScale( VOXELS[ 0 ], PLANE_SPACING_0 ), FACTORS, TIMEPOINTS );
		assertShearedSetup( spark, 1, SHEARS[ 1 ], SIZES[ 1 ], VOXELS[ 1 ], calScale( VOXELS[ 1 ], VOXELS[ 1 ][ 2 ] ), FACTORS, TIMEPOINTS );

		// the unsheared view setup is as in the input
		final ViewSetup unsheared = spark.getSequenceDescription().getViewSetups().get( 2 );
		assertNull( Shear.of( unsheared ) );
		assertArrayEquals( SIZES[ 2 ], unsheared.getSize().dimensionsAsLongArray() );
		assertArrayEquals( VOXELS[ 2 ], unsheared.getVoxelSize().dimensionsAsDoubleArray(), 0 );
		assertArrayEquals(
				input.getViewRegistrations().getViewRegistration( new ViewId( 1, 2 ) ).getModel().getRowPackedCopy(),
				spark.getViewRegistrations().getViewRegistration( new ViewId( 1, 2 ) ).getModel().getRowPackedCopy(), 0 );

		// the container: raw stacks (the datasets have the raw sizes, not those of the canvases)
		final N5Reader n5 = URITools.instantiateN5Reader( format, sparkContainer.toUri() );

		for ( int s = 0; s < SIZES.length; ++s )
			for ( final int tp : TIMEPOINTS )
			{
				final String dataset = N5ApiTools.createBDVPath( new ViewId( tp, s ), 0, format );
				assertTrue( n5.datasetExists( dataset ), dataset );
				assertArrayEquals( SIZES[ s ], Arrays.copyOf( n5.getDatasetAttributes( dataset ).getDimensions(), 3 ), dataset );
			}

		n5.close();

		// the XML says so
		final String xml = new String( Files.readAllBytes( sparkXml ), StandardCharsets.UTF_8 );
		assertTrue( xml.contains( "<ImageLoader format=\"shear.viewerimgloader\">" ), xml );
		assertTrue( xml.contains( "<Attributes name=\"shear\">" ), xml );

		// the record of the resave is the one multiview-reconstruction writes: it renders the same options
		final ActionRecord record = lastRecord( spark );
		assertEquals( "resave", record.getActionId() );

		for ( final String key : new String[] { "shearX", "shearY", "planeSpacing", "downsampling", "storage", "blockSize", "blockScale", "compression", "useSharding", "dropExistingContent" } )
			assertEquals( lastRecord( mvr ).getParams().get( key ), record.getParams().get( key ), key );

		assertEquals( "0=3.4;1=-2.3", record.getParams().get( "shearX" ) );

		// a second resave of both results to the other format, without shear options: raw stacks again, the shear kept
		final StorageFormat format2 = format == StorageFormat.N5 ? StorageFormat.ZARR : StorageFormat.N5;

		final ParametersResaveN5Api p2 = ShearTestData.resaveParameters( tempDir.resolve( "mvr" ), "second", format2, FACTORS, input );
		final SpimData2 mvr2 = Resave_N5Api.resaveN5( new XmlIoSpimData2().load( p.xmlURI ), ShearTestData.allViews( input ), p2, true, p.xmlURI );
		assertNotNull( mvr2 );

		final Path sparkXml2 = sparkDir.resolve( "second.xml" );
		final Path sparkContainer2 = sparkDir.resolve( new File( p2.n5URI ).getName() );

		final List< String > args2 = renderedArguments( lastRecord( mvr2 ), sparkXml2, sparkContainer2 );
		replaceValue( args2, "-x", sparkXml.toString() );

		assertFalse( args2.contains( "--shearX" ) || args2.contains( "--shearY" ) || args2.contains( "--planeSpacing" ), args2.toString() );
		assertEquals( 0, run( args2 ), args2.toString() );

		assertSameDataset( p2.xmlURI, sparkXml2.toUri(), TIMEPOINTS );

		final SpimData2 spark2 = new XmlIoSpimData2().load( sparkXml2.toUri() );

		assertEquals( format2 == StorageFormat.N5 ? N5ImageLoader.class : AllenOMEZarrLoader.class, loader( spark2 ).getUnderlyingImgLoader().getClass() );
		assertShearedSetup( spark2, 0, SHEARS[ 0 ], SIZES[ 0 ], new double[] { 0.1, 0.2, PLANE_SPACING_0 }, calScale( VOXELS[ 0 ], PLANE_SPACING_0 ), FACTORS, TIMEPOINTS );
		assertShearedSetup( spark2, 1, SHEARS[ 1 ], SIZES[ 1 ], VOXELS[ 1 ], calScale( VOXELS[ 1 ], VOXELS[ 1 ][ 2 ] ), FACTORS, TIMEPOINTS );
		assertNull( lastRecord( spark2 ).getParams().get( "shearX" ) );

		// the shear a view setup has may be named again; another one is refused, and nothing is written
		final List< String > again = new ArrayList<>( Arrays.asList( "-x", sparkXml.toString(), "-xo", sparkDir.resolve( "third.xml" ).toString(), "-o", sparkDir.resolve( "third.n5" ).toString(),
				"-s", "N5", "--blockSize", "32,32,8", "--blockScale", "2,2,1", "--localSparkBindAddress", "--dryRun" ) );
		again.addAll( Arrays.asList( "--shearX", "0=3.4" ) );
		assertEquals( 0, run( again ), again.toString() );

		again.set( again.size() - 1, "0=3.5" );
		replaceValue( again, "-xo", sparkDir.resolve( "fourth.xml" ).toString() );
		replaceValue( again, "-o", sparkDir.resolve( "fourth.n5" ).toString() );
		assertNotEquals( 0, run( again ), again.toString() );
		assertFalse( Files.exists( sparkDir.resolve( "fourth.n5" ) ) );
		assertFalse( Files.exists( sparkDir.resolve( "fourth.xml" ) ) );
	}

	@Test
	public void sameDatasetAsMultiviewReconstructionN5() throws Exception
	{
		sameDatasetAsMultiviewReconstruction( StorageFormat.N5 );
	}

	@Test
	public void sameDatasetAsMultiviewReconstructionOMEZarr() throws Exception
	{
		sameDatasetAsMultiviewReconstruction( StorageFormat.ZARR );
	}

	/**
	 * Without {@code -ds} the levels are those multiview-reconstruction proposes for sheared stacks (z joins late), given
	 * levels that break the rule are refused before anything is written; the options in their other forms (one value
	 * for all view setups, ranges); and without shear options the resave is what it always was.
	 */
	@Test
	public void levelsAndOptions() throws Exception
	{
		// one stack, long enough in x and y for three levels
		final long[][] sizes = new long[][] { { 520, 260, 24 }, { 520, 260, 24 } };
		final double[][] voxels = new double[][] { { 1, 1, 2 }, { 1, 1, 2 } };
		final int[] timepoints = new int[] { 0 };

		final Path inDir = tempDir.resolve( "in" );
		final SpimData2 input = ShearTestData.rawDataset( inDir, sizes, voxels, timepoints );
		final String inputXml = inDir.resolve( "dataset.xml" ).toString();

		// the unsheared proposal joins z at once, (2,2,2); 1.5 / 2 = 0.75 px is too far, 1.5 / 4 = 0.375 px is fine
		assertEquals( "[[1, 1, 1], [2, 2, 2], [4, 4, 4]]", Arrays.deepToString( ShearPyramid.proposeMipmaps( input.getSequenceDescription().getViewSetupsOrdered() ).get( 0 ).getExportResolutions() ) );
		final int[][] factors = new int[][] { { 1, 1, 1 }, { 2, 2, 1 }, { 4, 4, 2 } };

		final Path outDir = tempDir.resolve( "out" );
		final List< String > base = Arrays.asList( "-x", inputXml, "-s", "N5", "--blockSize", "64,64,16", "--blockScale", "2,2,1", "--localSparkBindAddress" );

		// given levels that break the rule: refused with the message of ShearPyramid, nothing is written
		final List< String > refused = new ArrayList<>( base );
		refused.addAll( Arrays.asList( "-xo", outDir.resolve( "refused.xml" ).toString(), "-o", outDir.resolve( "refused.n5" ).toString(), "--shearX", "1.5", "--shearY", "0-1=-0.6", "-ds", "1,1,1;2,2,2" ) );

		final StringBuilder err = new StringBuilder();
		assertNotEquals( 0, runCapturingErr( refused, err ) );
		assertTrue( err.toString().contains( "cannot be used for the sheared view setup 0" ) && err.toString().contains( "at most 0.5 px are allowed" ), err.toString() );
		assertFalse( Files.exists( outDir.resolve( "refused.n5" ) ) );
		assertFalse( Files.exists( outDir.resolve( "refused.xml" ) ) );

		// what cannot be read or used is refused as well
		for ( final String[] bad : new String[][] { { "--shearX", "0-1=abc" }, { "--shearX", "0=1.5", "--shearX", "0-1=2" }, { "--shearX", "7=1.5" }, { "--planeSpacing", "0=1.5" }, { "--shearX", "0=1.5", "--planeSpacing", "0=-1" } } )
		{
			final List< String > args = new ArrayList<>( base );
			args.addAll( Arrays.asList( "-xo", outDir.resolve( "refused.xml" ).toString(), "-o", outDir.resolve( "refused.n5" ).toString() ) );
			args.addAll( Arrays.asList( bad ) );

			assertNotEquals( 0, run( args ), args.toString() );
			assertFalse( Files.exists( outDir.resolve( "refused.n5" ) ), args.toString() );
			assertFalse( Files.exists( outDir.resolve( "refused.xml" ) ), args.toString() );
		}

		// just a value, also a negative one, stands for all view setups; a dry run says what the shear does to them
		final List< String > dry = new ArrayList<>( base );
		dry.addAll( Arrays.asList( "-xo", outDir.resolve( "dry.xml" ).toString(), "-o", outDir.resolve( "dry.n5" ).toString(), "--shearX", "1.5", "--shearY", "-0.6", "--dryRun" ) );

		final StringBuilder out = new StringBuilder();
		assertEquals( 0, TestSparkResaveLocal.run( dry, out ), dry.toString() );
		assertTrue( out.toString().contains( "Sheared stacks: View setups 0-1: shear (1.5, -0.6) px per plane = (2, -1) whole pixels + leftover (-0.5, 0.4); z voxel size 2.0 micrometer (kept); image size 520x260x24 -> 566x283x24" ), out.toString() );
		assertTrue( out.toString().contains( "Downsamplings: [[1, 1, 1], [2, 2, 1], [4, 4, 2]]" ), out.toString() );
		assertFalse( Files.exists( outDir.resolve( "dry.xml" ) ) );

		// no levels given: those proposed for sheared stacks, as multiview-reconstruction does
		final ParametersResaveN5Api p = ShearTestData.resaveParameters( tempDir.resolve( "mvr" ), "sheared", StorageFormat.N5, null, input );
		p.shear = new HashMap<>();
		p.shear.put( 0, new double[] { 1.5, -0.6 } );
		p.shear.put( 1, new double[] { 1.5, -0.6 } );

		final SpimData2 mvr = Resave_N5Api.resaveN5( input, ShearTestData.allViews( input ), p, true, inDir.resolve( "dataset.xml" ).toUri() );
		assertNotNull( mvr );
		assertEquals( "0-1=1.5", lastRecord( mvr ).getParams().get( "shearX" ) );

		final List< String > proposed = new ArrayList<>( base );
		proposed.addAll( Arrays.asList( "-xo", outDir.resolve( "sheared.xml" ).toString(), "-o", outDir.resolve( "sheared.n5" ).toString(), "--shearX", "1.5", "--shearY", "0-1=-0.6" ) );
		assertEquals( 0, run( proposed ), proposed.toString() );

		assertSameDataset( p.xmlURI, outDir.resolve( "sheared.xml" ).toUri(), timepoints );

		final SpimData2 spark = new XmlIoSpimData2().load( outDir.resolve( "sheared.xml" ).toUri() );

		for ( int s = 0; s < 2; ++s )
			assertShearedSetup( spark, s, new double[] { 1.5, -0.6 }, sizes[ s ], voxels[ s ], new double[] { 1, 1, 2 }, factors, timepoints );

		// both view setups share one shear
		assertTrue( Shear.of( spark.getSequenceDescription().getViewSetups().get( 0 ) ) == Shear.of( spark.getSequenceDescription().getViewSetups().get( 1 ) ) );

		// the levels that were written are recorded although none were given
		assertEquals( "1,1,1;2,2,1;4,4,2", lastRecord( spark ).getParams().get( "downsampling" ) );
		assertEquals( "0-1=1.5", lastRecord( spark ).getParams().get( "shearX" ) );
		assertEquals( "0-1=-0.6", lastRecord( spark ).getParams().get( "shearY" ) );
		assertNull( lastRecord( spark ).getParams().get( "planeSpacing" ) );

		// without shear options: the resave it always was (the dataset as loaded with the new loader, the usual levels)
		final List< String > plain = new ArrayList<>( base );
		plain.addAll( Arrays.asList( "-xo", outDir.resolve( "plain.xml" ).toString(), "-o", outDir.resolve( "plain.n5" ).toString() ) );
		assertEquals( 0, run( plain ), plain.toString() );

		final SpimData2 unsheared = new XmlIoSpimData2().load( outDir.resolve( "plain.xml" ).toUri() );
		assertEquals( N5ImageLoader.class, unsheared.getSequenceDescription().getImgLoader().getClass() );
		assertNull( Shear.of( unsheared.getSequenceDescription().getViewSetups().get( 0 ) ) );
		assertArrayEquals( sizes[ 0 ], unsheared.getSequenceDescription().getViewSetups().get( 0 ).getSize().dimensionsAsLongArray() );
		assertArrayEquals( new double[][] { { 1, 1, 1 }, { 2, 2, 2 }, { 4, 4, 4 } }, ( ( N5ImageLoader ) unsheared.getSequenceDescription().getImgLoader() ).getSetupImgLoader( 0 ).getMipmapResolutions() );
		assertTrue( unsheared.getActionHistory().isEmpty() );
		assertArrayEquals(
				input.getViewRegistrations().getViewRegistration( new ViewId( 0, 1 ) ).getModel().getRowPackedCopy(),
				unsheared.getViewRegistrations().getViewRegistration( new ViewId( 0, 1 ) ).getModel().getRowPackedCopy(), 0 );

		final String xml = new String( Files.readAllBytes( outDir.resolve( "plain.xml" ) ), StandardCharsets.UTF_8 );
		assertFalse( xml.contains( "shear" ), xml );
	}

	/**
	 * To OME-Zarr v2: an ordinary resave writes an XML that opens (the loader gets the format of the container), and a
	 * resave with a shear writes what multiview-reconstruction writes.
	 */
	@Test
	public void zarrV2() throws Exception
	{
		final long[][] sizes = new long[][] { { 48, 40, 10 }, { 40, 48, 12 } };
		final double[][] voxels = new double[][] { { 0.2, 0.2, 0.5 }, { 0.2, 0.2, 0.5 } };
		final int[] timepoints = new int[] { 0 };
		final int[][] factors = new int[][] { { 1, 1, 1 }, { 2, 2, 1 } };

		final Path inDir = tempDir.resolve( "in" );
		final SpimData2 input = ShearTestData.rawDataset( inDir, sizes, voxels, timepoints );
		final Path outDir = tempDir.resolve( "out" );

		final List< String > base = Arrays.asList( "-x", inDir.resolve( "dataset.xml" ).toString(), "-s", "ZARR2", "-c", "Gzip", "--blockSize", "32,32,8", "--blockScale", "2,2,1", "-ds", "1,1,1;2,2,1", "--localSparkBindAddress" );

		final List< String > plain = new ArrayList<>( base );
		plain.addAll( Arrays.asList( "-xo", outDir.resolve( "plain.xml" ).toString(), "-o", outDir.resolve( "plain.ome.zarr" ).toString() ) );
		assertEquals( 0, run( plain ), plain.toString() );

		final SpimData2 unsheared = new XmlIoSpimData2().load( outDir.resolve( "plain.xml" ).toUri() );
		assertEquals( AllenOMEZarrLoader.class, unsheared.getSequenceDescription().getImgLoader().getClass() );
		assertEquals( StorageFormat.ZARR2, ( ( AllenOMEZarrLoader ) unsheared.getSequenceDescription().getImgLoader() ).getFormat() );

		for ( int s = 0; s < sizes.length; ++s )
		{
			@SuppressWarnings( "unchecked" )
			final RandomAccessibleInterval< UnsignedShortType > img = ( RandomAccessibleInterval< UnsignedShortType > ) unsheared.getSequenceDescription().getImgLoader().getSetupImgLoader( s ).getImage( 0 );
			assertArrayEquals( sizes[ s ], img.dimensionsAsLongArray() );

			final Cursor< UnsignedShortType > c = Views.iterable( img ).localizingCursor();

			while ( c.hasNext() )
				if ( c.next().get() != ShearTestData.pixel( 0, s, c.getLongPosition( 0 ), c.getLongPosition( 1 ), c.getLongPosition( 2 ) ) )
					assertEquals( ShearTestData.pixel( 0, s, c.getLongPosition( 0 ), c.getLongPosition( 1 ), c.getLongPosition( 2 ) ), c.get().get() );
		}

		// with a shear in y, for one of the two view setups
		final ParametersResaveN5Api p = ShearTestData.resaveParameters( tempDir.resolve( "mvr" ), "sheared", StorageFormat.ZARR2, factors, input );
		p.shear = Collections.singletonMap( 1, new double[] { 0, -1.7 } );
		p.planeSpacing = Collections.singletonMap( 1, 0.3 );

		final SpimData2 mvr = Resave_N5Api.resaveN5( input, ShearTestData.allViews( input ), p, true, inDir.resolve( "dataset.xml" ).toUri() );
		assertNotNull( mvr );

		final List< String > args = renderedArguments( lastRecord( mvr ), outDir.resolve( "sheared.xml" ), outDir.resolve( "sheared.ome.zarr" ) );

		assertTrue( values( args, "--shearX" ).isEmpty(), args.toString() );
		assertEquals( Arrays.asList( "1=-1.7" ), values( args, "--shearY" ), args.toString() );
		assertEquals( Arrays.asList( "1=0.3" ), values( args, "--planeSpacing" ), args.toString() );
		assertEquals( Arrays.asList( "ZARR2" ), values( args, "-s" ), args.toString() );
		assertEquals( 0, run( args ), args.toString() );

		assertSameDataset( p.xmlURI, outDir.resolve( "sheared.xml" ).toUri(), timepoints );

		final SpimData2 spark = new XmlIoSpimData2().load( outDir.resolve( "sheared.xml" ).toUri() );

		assertEquals( StorageFormat.ZARR2, ( ( AllenOMEZarrLoader ) loader( spark ).getUnderlyingImgLoader() ).getFormat() );
		assertNull( Shear.of( spark.getSequenceDescription().getViewSetups().get( 0 ) ) );
		assertShearedSetup( spark, 1, new double[] { 0, -1.7 }, sizes[ 1 ], new double[] { 0.2, 0.2, 0.3 }, new double[] { 1, 1, 1.5 }, factors, timepoints );
	}

	static int runCapturingErr( final List< String > args, final StringBuilder err )
	{
		System.setProperty( "spark.master", "local[*]" );

		final java.io.StringWriter writer = new java.io.StringWriter();
		final CommandLine commandLine = new CommandLine( new SparkResaveN5() );
		commandLine.setErr( new java.io.PrintWriter( writer, true ) );

		try
		{
			return commandLine.execute( args.toArray( new String[ 0 ] ) );
		}
		finally
		{
			err.append( writer );
		}
	}

	static void addInterestPoints( final SpimData2 data, final ViewId viewId, final String label, final int n )
	{
		final ArrayList< InterestPoint > points = new ArrayList<>();

		for ( int i = 0; i < n; ++i )
			points.add( new InterestPoint( i, new double[] { 3 + i, 5 + 2 * i, 1 + i % 7 } ) );

		final InterestPoints list = InterestPoints.newInstance( data.getBasePathURI(), viewId, label );
		list.setInterestPoints( points );
		list.setCorrespondingInterestPoints( new ArrayList<>() );
		list.setParameters( "test points" );

		data.getViewInterestPoints().getViewInterestPointLists( viewId ).addInterestPointList( label, list );
	}

	/** n correspondences between the first n points of a label of two views, in both lists */
	static void addCorrespondences( final SpimData2 data, final ViewId a, final ViewId b, final String label, final int n )
	{
		for ( final ViewId[] pair : new ViewId[][] { { a, b }, { b, a } } )
		{
			final InterestPoints list = data.getViewInterestPoints().getViewInterestPointLists( pair[ 0 ] ).getInterestPointList( label );
			final ArrayList< CorrespondingInterestPoints > correspondences = new ArrayList<>( list.getCorrespondingInterestPointsCopy() );

			for ( int i = 0; i < n; ++i )
				correspondences.add( new CorrespondingInterestPoints( i, pair[ 1 ], label, i ) );

			list.setCorrespondingInterestPoints( correspondences );
		}
	}

	static Set< String > partners( final InterestPoints list )
	{
		return list.getCorrespondingInterestPointsCopy().stream().map( c -> c.getCorrespondingViewId().getTimePointId() + "," + c.getCorrespondingViewId().getViewSetupId() ).collect( Collectors.toSet() );
	}

	static Set< String > labels( final SpimData2 data, final ViewId viewId )
	{
		final ViewInterestPointLists lists = data.getViewInterestPoints().getViewInterestPoints().get( viewId );

		return lists == null ? new HashSet<>() : new HashSet<>( lists.getHashMap().keySet() );
	}

	/**
	 * Interest points of views that become sheared stop the resave, before anything is written; with
	 * {@code --dropExistingContent} the resave writes what multiview-reconstruction writes with that permission: the
	 * sheared views without interest points, the other views with theirs, without the correspondences to the sheared
	 * views. Interest points of views that stay unsheared never stop a resave.
	 */
	@Test
	public void existingContentNeedsTheDropFlag() throws Exception
	{
		// view setups 0 and 1 become sheared, 2 and 3 do not
		final long[][] sizes = new long[][] { { 48, 40, 10 }, { 48, 40, 10 }, { 48, 40, 10 }, { 48, 40, 10 } };
		final double[][] voxels = new double[][] { { 0.2, 0.2, 0.5 }, { 0.2, 0.2, 0.5 }, { 0.2, 0.2, 0.5 }, { 0.2, 0.2, 0.5 } };
		final int[] timepoints = new int[] { 0 };
		final int[][] factors = new int[][] { { 1, 1, 1 }, { 2, 2, 1 } };

		// two copies of the same dataset, one for each program: the resave is written next to its input, the interest
		// points of the views that stay unsheared are in the store both XMLs of a directory share
		final Map< String, SpimData2 > inputs = new TreeMap<>();

		for ( final String who : new String[] { "mvr", "spark" } )
		{
			final SpimData2 input = ShearTestData.rawDataset( tempDir.resolve( who ), sizes, voxels, timepoints );

			// interest points 'beads' in all views, 'nuclei' in views 1 and 3; correspondences 0-1, 0-2, 1-2, 2-3 ('beads')
			for ( int s = 0; s < 4; ++s )
				addInterestPoints( input, new ViewId( 0, s ), "beads", 20 );

			addInterestPoints( input, new ViewId( 0, 1 ), "nuclei", 8 );
			addInterestPoints( input, new ViewId( 0, 3 ), "nuclei", 8 );

			addCorrespondences( input, new ViewId( 0, 0 ), new ViewId( 0, 1 ), "beads", 5 );
			addCorrespondences( input, new ViewId( 0, 0 ), new ViewId( 0, 2 ), "beads", 6 );
			addCorrespondences( input, new ViewId( 0, 1 ), new ViewId( 0, 2 ), "beads", 7 );
			addCorrespondences( input, new ViewId( 0, 2 ), new ViewId( 0, 3 ), "beads", 9 );

			assertTrue( new XmlIoSpimData2().save( input, tempDir.resolve( who ).resolve( "dataset.xml" ).toUri() ) );

			inputs.put( who, input );
		}

		final Path sparkDir = tempDir.resolve( "spark" );
		final byte[] inputXmlBytes = Files.readAllBytes( sparkDir.resolve( "dataset.xml" ) );

		final List< String > base = Arrays.asList( "-x", sparkDir.resolve( "dataset.xml" ).toString(), "-xo", sparkDir.resolve( "sheared.xml" ).toString(), "-o", sparkDir.resolve( "sheared.n5" ).toString(),
				"-s", "N5", "-c", "Gzip", "--blockSize", "32,32,8", "--blockScale", "2,2,1", "-ds", "1,1,1;2,2,1", "--localSparkBindAddress" );

		// refused, with what would be lost, and nothing is written
		final List< String > refused = new ArrayList<>( base );
		refused.addAll( Arrays.asList( "--shearX", "0-1=2" ) );

		final StringBuilder err = new StringBuilder();
		assertNotEquals( 0, runCapturingErr( refused, err ) );
		assertTrue( err.toString().contains( "the interest points 'beads' of 2 view(s)" ) && err.toString().contains( "the interest points 'nuclei' of 1 view(s)" ) && err.toString().contains( "--dropExistingContent" ), err.toString() );
		assertFalse( Files.exists( sparkDir.resolve( "sheared.n5" ) ) );
		assertFalse( Files.exists( sparkDir.resolve( "sheared.xml" ) ) );
		assertArrayEquals( inputXmlBytes, Files.readAllBytes( sparkDir.resolve( "dataset.xml" ) ) );

		// content of views that stay unsheared is no reason to refuse (the flag is not needed, and a dry run says so)
		final List< String > others = new ArrayList<>( base );
		replaceValue( others, "-xo", sparkDir.resolve( "others.xml" ).toString() );
		replaceValue( others, "-o", sparkDir.resolve( "others.n5" ).toString() );
		others.addAll( Arrays.asList( "--shearX", "0-1=0", "--dryRun" ) );
		assertEquals( 0, run( others ), others.toString() );

		// with the flag: what multiview-reconstruction writes with that permission
		final ParametersResaveN5Api p = ShearTestData.resaveParameters( tempDir.resolve( "mvr" ), "sheared", StorageFormat.N5, factors, inputs.get( "mvr" ) );
		p.shear = new HashMap<>();
		p.shear.put( 0, new double[] { 2, 0 } );
		p.shear.put( 1, new double[] { 2, 0 } );

		assertNull( Resave_N5Api.resaveN5( inputs.get( "mvr" ), ShearTestData.allViews( inputs.get( "mvr" ) ), p, true, tempDir.resolve( "mvr" ).resolve( "dataset.xml" ).toUri() ) );

		p.dropExistingContent = true;

		final SpimData2 mvr = Resave_N5Api.resaveN5( inputs.get( "mvr" ), ShearTestData.allViews( inputs.get( "mvr" ) ), p, true, tempDir.resolve( "mvr" ).resolve( "dataset.xml" ).toUri() );
		assertNotNull( mvr );

		final List< String > args = renderedArguments( lastRecord( mvr ), sparkDir.resolve( "sheared.xml" ), sparkDir.resolve( "sheared.n5" ) );
		replaceValue( args, "-x", sparkDir.resolve( "dataset.xml" ).toString() );

		assertEquals( Arrays.asList( "0-1=2.0" ), values( args, "--shearX" ), args.toString() );
		assertTrue( args.contains( "--dropExistingContent" ), args.toString() );
		assertEquals( 0, run( args ), args.toString() );

		assertSameDataset( p.xmlURI, sparkDir.resolve( "sheared.xml" ).toUri(), timepoints );

		final SpimData2 spark = new XmlIoSpimData2().load( sparkDir.resolve( "sheared.xml" ).toUri() );

		for ( int s = 0; s < 2; ++s )
		{
			assertNotNull( Shear.of( spark.getSequenceDescription().getViewSetups().get( s ) ) );
			assertTrue( labels( spark, new ViewId( 0, s ) ).isEmpty(), labels( spark, new ViewId( 0, s ) ).toString() );
		}

		assertEquals( new HashSet<>( Arrays.asList( "beads" ) ), labels( spark, new ViewId( 0, 2 ) ) );
		assertEquals( new HashSet<>( Arrays.asList( "beads", "nuclei" ) ), labels( spark, new ViewId( 0, 3 ) ) );

		final InterestPoints beads2 = spark.getViewInterestPoints().getViewInterestPointLists( new ViewId( 0, 2 ) ).getInterestPointList( "beads" );
		assertEquals( 20, beads2.getInterestPointsCopy().size() );
		assertEquals( 9, beads2.getCorrespondingInterestPointsCopy().size() );
		assertEquals( Collections.singleton( "0,3" ), partners( beads2 ) );
		assertEquals( Collections.singleton( "0,2" ), partners( spark.getViewInterestPoints().getViewInterestPointLists( new ViewId( 0, 3 ) ).getInterestPointList( "beads" ) ) );
		assertEquals( 8, spark.getViewInterestPoints().getViewInterestPointLists( new ViewId( 0, 3 ) ).getInterestPointList( "nuclei" ).getInterestPointsCopy().size() );

		assertEquals( "true", lastRecord( spark ).getParams().get( "dropExistingContent" ) );

		// the XML that was resaved is as it was
		assertArrayEquals( inputXmlBytes, Files.readAllBytes( sparkDir.resolve( "dataset.xml" ) ) );
	}

	/** what the options are read as */
	@Test
	public void optionValues()
	{
		final List< Integer > setups = Arrays.asList( 0, 1, 2, 3, 8 );

		assertEquals( new TreeMap<>( Map.of( 0, 13.52, 1, 13.52, 2, 6.23, 8, 6.23 ) ), SparkResaveN5.perSetup( Arrays.asList( "0-1=13.52", "2,8=6.23" ), setups, "--shearX" ) );
		assertEquals( new TreeMap<>( Map.of( 0, 13.52, 1, 13.52, 2, -6.23, 3, -6.23 ) ), SparkResaveN5.perSetup( Arrays.asList( "0-1=13.52;2-3=-6.23" ), setups, "--shearX" ) );
		assertEquals( new TreeMap<>( Map.of( 0, 2.0, 1, 2.0, 2, 2.0, 3, 2.0, 8, 2.0 ) ), SparkResaveN5.perSetup( Arrays.asList( "2" ), setups, "--shearX" ) );
		assertTrue( SparkResaveN5.perSetup( null, setups, "--shearX" ).isEmpty() );

		assertTrue( assertThrows( IllegalArgumentException.class, () -> SparkResaveN5.perSetup( Arrays.asList( "0-1=13.52", "1=2" ), setups, "--shearX" ) ).getMessage().contains( "names view setup 1 twice" ) );
		assertTrue( assertThrows( IllegalArgumentException.class, () -> SparkResaveN5.perSetup( Arrays.asList( "4=13.52" ), setups, "--shearY" ) ).getMessage().startsWith( "--shearY names view setup 4, which is not among the view setups that are resaved" ) );
		assertTrue( assertThrows( IllegalArgumentException.class, () -> SparkResaveN5.perSetup( Arrays.asList( "0=x" ), setups, "--planeSpacing" ) ).getMessage().startsWith( "--planeSpacing: Cannot read '0=x'" ) );

		final Map< Integer, double[] > shear = SparkResaveN5.shear( new TreeMap<>( Map.of( 0, 3.4, 1, -2.3 ) ), new TreeMap<>( Map.of( 1, 1.6, 2, 0.5 ) ) );
		assertEquals( new HashSet<>( Arrays.asList( 0, 1, 2 ) ), shear.keySet() );
		assertArrayEquals( new double[] { 3.4, 0 }, shear.get( 0 ), 0 );
		assertArrayEquals( new double[] { -2.3, 1.6 }, shear.get( 1 ), 0 );
		assertArrayEquals( new double[] { 0, 0.5 }, shear.get( 2 ), 0 );
	}
}

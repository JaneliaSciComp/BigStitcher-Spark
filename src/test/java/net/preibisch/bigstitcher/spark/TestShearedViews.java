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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.Callable;

import org.janelia.saalfeldlab.n5.N5Reader;
import org.janelia.saalfeldlab.n5.imglib2.N5Utils;
import org.janelia.saalfeldlab.n5.universe.StorageFormat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import mpicbg.spim.data.registration.ViewRegistration;
import mpicbg.spim.data.registration.ViewTransform;
import mpicbg.spim.data.sequence.ViewId;
import net.imglib2.FinalInterval;
import net.imglib2.FinalRealInterval;
import net.imglib2.Interval;
import net.imglib2.RandomAccessibleInterval;
import net.imglib2.RealInterval;
import net.imglib2.realtransform.AffineTransform3D;
import net.imglib2.type.numeric.integer.UnsignedByteType;
import net.imglib2.util.Intervals;
import net.preibisch.bigstitcher.spark.fusion.OverlappingViews;
import net.preibisch.bigstitcher.spark.render.HeadlessBdvRenderer;
import net.preibisch.bigstitcher.spark.util.ViewUtil;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.fiji.spimdata.ViewExtent;
import net.preibisch.mvrecon.fiji.spimdata.XmlIoSpimData2;
import net.preibisch.mvrecon.fiji.spimdata.shear.Shear;
import picocli.CommandLine;
import util.URITools;

/**
 * The commands on a dataset with a sheared (stage-scanned) view next to an ordinary one. The image of the sheared view
 * is its canvas, 156 pixels wide, of which its raw stack (48 pixels wide, every plane shifted by 12 more pixels) fills
 * less than a third: planning uses that footprint and not the canvas box (the views of a fusion block, the coverage
 * masks of {@code fusion}, the display range of {@code screenshot}), {@code split-images} refuses the dataset,
 * {@code apply-transformation} refuses a mirror in the pixel frame of the sheared view, and {@code clear-registrations}
 * treats the calibration with the leftover shear like any other entry. {@code stitching}, {@code match-intensities}
 * and {@code solve-intensities} refuse sheared views, {@code filter-views} keeps them sheared. For the ordinary view
 * nothing changes.
 */
public class TestShearedViews
{
	static final ViewId SHEARED = new ViewId( 0, 0 );
	static final ViewId ORDINARY = new ViewId( 0, 1 );

	static final long[] SIZE = new long[] { 48, 40, 10 };
	static final double SHEAR_X = 12.3;
	static final long CANVAS_WIDTH = 48 + 12 * 9;

	// voxel size 0.2 x 0.2 x 0.5: the calibration scales z by 2.5
	static final double CAL_Z = 2.5;

	@TempDir
	Path tempDir;

	Path xml;
	SpimData2 data;

	@BeforeEach
	void buildFixture() throws Exception
	{
		data = ShearTestData.shearedDataset( tempDir, new long[][] { SIZE, SIZE }, new double[][] { { 0.2, 0.2, 0.5 }, { 0.2, 0.2, 0.5 } }, new int[] { 0 }, Collections.singletonMap( 0, new double[] { SHEAR_X, 0 } ) );
		xml = ShearTestData.shearedXml( tempDir );

		assertNotNull( Shear.of( data.getSequenceDescription().getViewSetups().get( 0 ) ) );
		assertNull( Shear.of( data.getSequenceDescription().getViewSetups().get( 1 ) ) );
		assertArrayEquals( new long[] { CANVAS_WIDTH, 40, 10 }, data.getSequenceDescription().getViewSetups().get( 0 ).getSize().dimensionsAsLongArray() );
	}

	SpimData2 load() throws Exception
	{
		return new XmlIoSpimData2().load( xml.toUri() );
	}

	/** where a raw pixel of the sheared view is in the world: calibration and translation of {@link ShearTestData} */
	static double[] worldOfShearedRawPixel( final double x, final double y, final double z )
	{
		final double[] t = ShearTestData.translation( 0 );

		return new double[] { x + SHEAR_X * z + t[ 0 ], y + t[ 1 ], CAL_Z * z + t[ 2 ] };
	}

	static AffineTransform3D model( final SpimData2 data, final ViewId viewId )
	{
		final ViewRegistration r = data.getViewRegistrations().getViewRegistration( viewId );
		r.updateModel();

		return r.getModel();
	}

	/** runs a command, returns its exit code, and appends what it prints (System.out, System.err, picocli's error output) to {@code output} */
	static int run( final Callable< Void > command, final StringBuilder output, final String... args )
	{
		System.setProperty( "spark.master", "local[*]" );

		final PrintStream out = System.out;
		final PrintStream err = System.err;
		final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
		final StringWriter picocliErr = new StringWriter();

		System.setOut( new PrintStream( buffer, true ) );
		System.setErr( new PrintStream( buffer, true ) );

		try
		{
			final CommandLine commandLine = new CommandLine( command );
			commandLine.setErr( new PrintWriter( picocliErr, true ) );

			return commandLine.execute( args );
		}
		finally
		{
			System.setOut( out );
			System.setErr( err );
			output.append( buffer.toString() ).append( picocliErr );
			out.print( buffer.toString() + picocliErr );
		}
	}

	static List< String > names( final SpimData2 data, final ViewId viewId )
	{
		final List< String > names = new ArrayList<>();

		for ( final ViewTransform t : data.getViewRegistrations().getViewRegistration( viewId ).getTransformList() )
			names.add( t.getName() );

		return names;
	}

	/** split-images refuses the dataset before anything is written; nothing but the message */
	@Test
	public void splitImagesRefusesShearedViews() throws Exception
	{
		final byte[] before = Files.readAllBytes( xml );
		final Path out = tempDir.resolve( "split.xml" );

		final StringBuilder output = new StringBuilder();
		final int exit = run( new SplitDatasets(), output,
				"-x", xml.toString(), "-xo", out.toString(),
				"--splitMethod", "uniform", "-tis", "32,32,8", "-to", "8,8,2", "--disableOptimization",
				"-fip", "NONE", "--localSparkBindAddress" );

		assertNotEquals( 0, exit );
		assertTrue( output.toString().contains( "Splitting sheared views is not supported yet: 1 of the 2 view setups of this dataset are sheared (stage-scanned), e.g. view setup 0." ), output.toString() );
		assertFalse( Files.exists( out ) );
		assertArrayEquals( before, Files.readAllBytes( xml ) );
	}

	/**
	 * The commands that cannot process sheared views yet refuse them before anything is computed or written, with one
	 * message ({@code ViewUtil.shearedViewsNotSupported}): {@code stitching} (the phase correlation of BigStitcher),
	 * {@code match-intensities} and {@code solve-intensities}. With only the ordinary view selected a command is not
	 * refused.
	 */
	@Test
	public void stitchingAndIntensityCommandsRefuseShearedViews() throws Exception
	{
		final byte[] before = Files.readAllBytes( xml );
		final String selected = " is not supported for sheared (stage-scanned) views yet: 1 of the 2 selected views are sheared (e.g. tpId=0 setupId=0).";

		StringBuilder output = new StringBuilder();
		assertNotEquals( 0, run( new SparkPairwiseStitching(), output, "-x", xml.toString(), "--localSparkBindAddress" ) );
		assertTrue( output.toString().contains( "Pairwise stitching (stitching)" + selected ), output.toString() );
		assertTrue( output.toString().contains( "Please align sheared tiles with interest points" ), output.toString() );
		assertArrayEquals( before, Files.readAllBytes( xml ) );

		final Path matches = tempDir.resolve( "matches" );

		output = new StringBuilder();
		assertNotEquals( 0, run( new SparkIntensityMatching(), output, "-x", xml.toString(), "-o", matches.toUri().toString(), "--localSparkBindAddress" ) );
		assertTrue( output.toString().contains( "Intensity matching (match-intensities)" + selected ), output.toString() );
		assertFalse( Files.exists( matches ) );

		final Path coefficients = tempDir.resolve( "coefficients.n5" );

		output = new StringBuilder();
		assertNotEquals( 0, run( new IntensitySolver(), output, "-x", xml.toString(), "--matchesPath", matches.toUri().toString(), "-o", coefficients.toString() ) );
		assertTrue( output.toString().contains( "Solving intensity coefficients (solve-intensities)" + selected ), output.toString() );
		assertFalse( Files.exists( coefficients ) );

		// the ordinary view alone is not refused (one view: there is no pair to stitch)
		output = new StringBuilder();
		assertEquals( 0, run( new SparkPairwiseStitching(), output, "-x", xml.toString(), "-vi", "0,1", "--localSparkBindAddress" ), output.toString() );
		assertFalse( output.toString().contains( "is not supported for sheared" ), output.toString() );
		assertTrue( output.toString().contains( "no pairs to compare, stopping." ), output.toString() );

		assertArrayEquals( before, Files.readAllBytes( xml ) );
	}

	/**
	 * {@code filter-views} keeps a sheared view sheared: the shear of its view setup, the canvas as its size, the
	 * loader for sheared views and the calibration with the leftover; {@code transform-points} takes points of a
	 * sheared view in the pixels of its canvas and says so.
	 */
	@Test
	public void filterViewsAndTransformPoints() throws Exception
	{
		final Path filtered = tempDir.resolve( "filtered.xml" );

		StringBuilder output = new StringBuilder();
		assertEquals( 0, run( new Filter_Views(), output, "-x", xml.toString(), "-xo", filtered.toString(), "--views", "0" ), output.toString() );

		final SpimData2 kept = new XmlIoSpimData2().load( filtered.toUri() );

		assertEquals( 1, kept.getSequenceDescription().getViewSetups().size() );
		assertNotNull( Shear.of( kept.getSequenceDescription().getViewSetups().get( 0 ) ) );
		assertEquals( SHEAR_X, Shear.of( kept.getSequenceDescription().getViewSetups().get( 0 ) ).getShearX(), 0.0 );
		assertArrayEquals( new long[] { CANVAS_WIDTH, 40, 10 }, kept.getSequenceDescription().getViewSetups().get( 0 ).getSize().dimensionsAsLongArray() );
		assertArrayEquals( model( data, SHEARED ).getRowPackedCopy(), model( kept, SHEARED ).getRowPackedCopy(), 0.0 );

		// the image is the canvas: raw pixel (5, 7, 3) lies at x = 5 + 12 * 3
		final RandomAccessibleInterval< ? > image = kept.getSequenceDescription().getImgLoader().getSetupImgLoader( 0 ).getImage( 0 );

		assertArrayEquals( new long[] { CANVAS_WIDTH, 40, 10 }, image.dimensionsAsLongArray() );
		assertEquals( ShearTestData.pixel( 0, 0, 5, 7, 3 ), ( ( net.imglib2.type.numeric.RealType< ? > ) image.getAt( 5 + 12 * 3, 7, 3 ) ).getRealDouble(), 0.0 );
		assertEquals( 0, ( ( net.imglib2.type.numeric.RealType< ? > ) image.getAt( 5, 7, 3 ) ).getRealDouble(), 0.0 );

		// transform-points: the canvas pixel of raw pixel (5, 7, 3) is mapped to where that raw pixel lies in the world
		output = new StringBuilder();
		assertEquals( 0, run( new TransformPoints(), output, "-x", xml.toString(), "-vi", "0,0", "-p", ( 5 + 12 * 3 ) + ",7,3" ), output.toString() );

		final double[] w = worldOfShearedRawPixel( 5, 7, 3 );

		assertTrue( output.toString().contains( "Note: tpId=0 setupId=0 is a sheared (stage-scanned) view. The points are taken as pixel coordinates of the view as it is loaded (its canvas" ), output.toString() );

		final String[] line = output.toString().trim().split( "\\R" );
		final String[] xyz = line[ line.length - 1 ].split( "," );

		for ( int d = 0; d < 3; ++d )
			assertEquals( w[ d ], Double.parseDouble( xyz[ d ] ), 1e-9 );

		output = new StringBuilder();
		assertEquals( 0, run( new TransformPoints(), output, "-x", xml.toString(), "-vi", "0,1", "-p", "5,7,3" ), output.toString() );
		assertFalse( output.toString().contains( "Note:" ), output.toString() );
	}

	/**
	 * A mirror that is applied first would mirror the leftover shear of a sheared view: refused, whether it is given as
	 * a mirror, a scaling or an affine, and nothing is changed. Mirrors that are applied last, mirrors of ordinary
	 * views and other transforms are applied as always.
	 */
	@Test
	public void mirrorAppliedFirstIsRefusedForShearedViews() throws Exception
	{
		final byte[] before = Files.readAllBytes( xml );

		for ( final String[] mirror : new String[][] { { "--mirror", "z" }, { "--mirror", "x" }, { "--scale", "1,1,-1" }, { "--affine", "1,0,0,0,0,-1,0,5,0,0,1,0" } } )
		{
			final StringBuilder output = new StringBuilder();
			run( new ApplyTransformation(), output, "-x", xml.toString(), mirror[ 0 ], mirror[ 1 ], "--applyFirst" );

			assertTrue( output.toString().contains( "ERROR: a mirror cannot be applied first (--applyFirst) to sheared (stage-scanned) views, and 1 of the 2 selected views are sheared (e.g. tpId=0 setupId=0)" ), output.toString() );
			assertArrayEquals( before, Files.readAllBytes( xml ), Arrays.toString( mirror ) );
		}

		// only the ordinary view: applied, at the pixel end of its list
		StringBuilder output = new StringBuilder();
		assertEquals( 0, run( new ApplyTransformation(), output, "-x", xml.toString(), "--mirror", "z", "--applyFirst", "-vi", "0,1" ) );
		assertFalse( output.toString().contains( "ERROR" ), output.toString() );

		SpimData2 after = load();
		assertEquals( Arrays.asList( "Translation", "calibration", "Mirror z" ), names( after, ORDINARY ) );
		assertEquals( Arrays.asList( "Translation", "calibration" ), names( after, SHEARED ) );

		// a mirror that is not applied first is allowed for the sheared view: it comes after the calibration
		output = new StringBuilder();
		assertEquals( 0, run( new ApplyTransformation(), output, "-x", xml.toString(), "--mirror", "z" ) );
		assertFalse( output.toString().contains( "ERROR" ), output.toString() );

		after = load();
		assertEquals( Arrays.asList( "Mirror z", "Translation", "calibration" ), names( after, SHEARED ) );

		// what does not mirror may be applied first (a scaling with two negative factors is a rotation)
		output = new StringBuilder();
		assertEquals( 0, run( new ApplyTransformation(), output, "-x", xml.toString(), "--scale", "-1,-1,1", "--applyFirst", "--name", "half turn" ) );
		assertFalse( output.toString().contains( "ERROR" ), output.toString() );

		after = load();
		assertEquals( Arrays.asList( "Mirror z", "Translation", "calibration", "half turn" ), names( after, SHEARED ) );

		assertTrue( ApplyTransformation.mirrors( after.getViewRegistrations().getViewRegistration( SHEARED ).getTransformList().get( 0 ).asAffine3D() ) );
		assertFalse( ApplyTransformation.mirrors( after.getViewRegistrations().getViewRegistration( SHEARED ).getTransformList().get( 3 ).asAffine3D() ) );
		assertFalse( ApplyTransformation.mirrors( new AffineTransform3D() ) );
	}

	/**
	 * The centre {@code --centerOnView} uses is the centre of the extent of a view: for the sheared view the centre of
	 * its raw stack where it lies in the world.
	 */
	@Test
	public void centreOfAShearedView() throws Exception
	{
		assertArrayEquals( worldOfShearedRawPixel( 23.5, 19.5, 4.5 ), ApplyTransformation.transformedCenter( data, SHEARED ), 1e-9 );

		final double[] t = ShearTestData.translation( 1 );
		assertArrayEquals( new double[] { 23.5 + t[ 0 ], 19.5 + t[ 1 ], CAL_Z * 4.5 + t[ 2 ] }, ApplyTransformation.transformedCenter( data, ORDINARY ), 1e-9 );
	}

	/**
	 * clear-registrations keeps and removes the calibration of a sheared view, which holds the leftover shear and is
	 * not a plain scaling, like any other entry; removing it is not blocked but says what goes with it.
	 */
	@Test
	public void clearRegistrationsAndTheCalibrationWithTheLeftover() throws Exception
	{
		final double[] calibration = data.getViewRegistrations().getViewRegistration( SHEARED ).getTransformList().get( 1 ).asAffine3D().getRowPackedCopy();

		// the leftover: 12.3 - 12 px per plane, next to the scaling
		assertEquals( SHEAR_X - 12, calibration[ 2 ], 1e-12 );
		assertEquals( CAL_Z, calibration[ 10 ], 1e-12 );

		StringBuilder output = new StringBuilder();
		assertEquals( 0, run( new ApplyTransformation(), output, "-x", xml.toString(), "--translate", "5,6,7" ) );
		assertEquals( 3, names( load(), SHEARED ).size() );

		// --keep 1: the calibration stays as it is, for both views
		output = new StringBuilder();
		assertEquals( 0, run( new ClearRegistrations(), output, "-x", xml.toString(), "--keep", "1" ) );
		assertFalse( output.toString().contains( "WARNING" ), output.toString() );

		SpimData2 after = load();
		assertEquals( Arrays.asList( "calibration" ), names( after, SHEARED ) );
		assertEquals( Arrays.asList( "calibration" ), names( after, ORDINARY ) );
		assertArrayEquals( calibration, after.getViewRegistrations().getViewRegistration( SHEARED ).getTransformList().get( 0 ).asAffine3D().getRowPackedCopy(), 0 );

		// --index: 1 removes what was applied second, the calibration (index 0) stays
		assertEquals( 0, run( new ApplyTransformation(), new StringBuilder(), "-x", xml.toString(), "--translate", "5,6,7" ) );

		output = new StringBuilder();
		assertEquals( 0, run( new ClearRegistrations(), output, "-x", xml.toString(), "--index", "1" ) );
		assertFalse( output.toString().contains( "WARNING" ), output.toString() );

		after = load();
		assertEquals( Arrays.asList( "calibration" ), names( after, SHEARED ) );
		assertArrayEquals( calibration, after.getViewRegistrations().getViewRegistration( SHEARED ).getTransformList().get( 0 ).asAffine3D().getRowPackedCopy(), 0 );

		// --index 0 removes the calibration: allowed, with a warning for the sheared view only
		output = new StringBuilder();
		assertEquals( 0, run( new ClearRegistrations(), output, "-x", xml.toString(), "--index", "0", "-vi", "0,1" ) );
		assertFalse( output.toString().contains( "WARNING" ), output.toString() );

		output = new StringBuilder();
		assertEquals( 0, run( new ClearRegistrations(), output, "-x", xml.toString(), "--index", "0" ) );
		assertTrue( output.toString().contains( "WARNING: Removing the first applied transformation (index 0) removed or replaced the calibration of 1 sheared (stage-scanned) view(s) (e.g. view setup 0), and with it their leftover shear" ), output.toString() );

		// (a view without transformations is read back with the identity)
		after = load();
		assertFalse( names( after, SHEARED ).contains( "calibration" ) );
		assertTrue( model( after, SHEARED ).isIdentity() );
	}

	/**
	 * The views of a fusion block: the sheared view is not asked for a block that only the padding of its canvas
	 * reaches; the ordinary view is chosen from the box of its image exactly as before.
	 */
	@Test
	public void viewsOfAFusionBlock() throws Exception
	{
		final List< ViewId > views = Arrays.asList( SHEARED, ORDINARY );
		final HashMap< ViewId, AffineTransform3D > registrations = new HashMap<>();

		for ( final ViewId v : views )
			registrations.put( v, model( data, v ) );

		// the bounding box of the sheared view is the box around its footprint
		final double[] lo = worldOfShearedRawPixel( 0, 0, 0 );
		final double[] hi = worldOfShearedRawPixel( 47, 39, 9 );
		final RealInterval footprintBounds = new FinalRealInterval( lo, hi );

		final Interval bounds = ViewUtil.getTransformedBoundingBox( data, SHEARED, registrations.get( SHEARED ) );

		for ( int d = 0; d < 3; ++d )
		{
			assertEquals( footprintBounds.realMin( d ), bounds.min( d ), 1.0 );
			assertEquals( footprintBounds.realMax( d ), bounds.max( d ), 1.0 );
		}

		// a block in the padding of the canvas: plane 0 of the raw stack ends at x = 47, the canvas goes on to 155
		final double[] inPadding = worldOfShearedRawPixel( 130, 15, 0.5 );
		final Interval paddingBlock = Intervals.createMinMax( ( long ) inPadding[ 0 ] - 8, 10, 0, ( long ) inPadding[ 0 ] + 8, 20, 2 );

		// the box of the canvas reaches the block, and so does the box around the footprint: only the footprint tells
		assertTrue( ViewUtil.overlaps( paddingBlock, bounds ) );
		assertFalse( ViewUtil.extentOverlaps( data, SHEARED, registrations.get( SHEARED ), Intervals.expand( paddingBlock, OverlappingViews.defaultAffineExpansion ) ) );
		assertTrue( OverlappingViews.findOverlappingViews( data, views, registrations, paddingBlock, OverlappingViews.defaultAffineExpansion ).isEmpty() );

		// the other empty corner of the canvas: the last plane starts at x = 108
		final double[] otherCorner = worldOfShearedRawPixel( -100, 15, 9 );
		final Interval otherBlock = Intervals.createMinMax( ( long ) otherCorner[ 0 ] - 5, 10, 21, ( long ) otherCorner[ 0 ] + 5, 20, 22 );
		assertTrue( ViewUtil.overlaps( otherBlock, bounds ) );
		assertEquals( Arrays.asList( ORDINARY ), OverlappingViews.findOverlappingViews( data, views, registrations, otherBlock, OverlappingViews.defaultAffineExpansion ) );

		// a block inside the footprint, and one that only touches its slanted face within the expansion
		final double[] inside = worldOfShearedRawPixel( 20, 15, 4 );
		final Interval insideBlock = Intervals.createMinMax( ( long ) inside[ 0 ] - 3, 10, ( long ) inside[ 2 ] - 1, ( long ) inside[ 0 ] + 3, 20, ( long ) inside[ 2 ] + 1 );
		assertTrue( OverlappingViews.findOverlappingViews( data, views, registrations, insideBlock, OverlappingViews.defaultAffineExpansion ).contains( SHEARED ) );

		final double[] face = worldOfShearedRawPixel( 47, 15, 4 );
		final Interval atFace = Intervals.createMinMax( ( long ) face[ 0 ] + 2, 10, ( long ) face[ 2 ], ( long ) face[ 0 ] + 6, 20, ( long ) face[ 2 ] );
		final Interval offFace = Intervals.createMinMax( ( long ) face[ 0 ] + 30, 10, ( long ) face[ 2 ], ( long ) face[ 0 ] + 34, 20, ( long ) face[ 2 ] );
		assertTrue( OverlappingViews.findOverlappingViews( data, Arrays.asList( SHEARED ), registrations, atFace, OverlappingViews.defaultAffineExpansion ).contains( SHEARED ) );
		assertTrue( OverlappingViews.findOverlappingViews( data, Arrays.asList( SHEARED ), registrations, offFace, OverlappingViews.defaultAffineExpansion ).isEmpty() );

		// the ordinary view: the box of its image under its registration, and the same choice as that box gives
		final AffineTransform3D t = registrations.get( ORDINARY );
		final Interval imageBounds = Intervals.smallestContainingInterval( t.estimateBounds( new FinalInterval( data.getSequenceDescription().getViewSetups().get( 1 ).getSize() ) ) );

		assertTrue( Intervals.equals( imageBounds, ViewUtil.getTransformedBoundingBox( data, ORDINARY, t ) ) );
		assertTrue( ViewExtent.of( data.getSequenceDescription().getViewSetups().get( 1 ) ).isImageBox() );

		for ( long x = -20; x <= 80; x += 7 )
			for ( long z = -10; z <= 40; z += 5 )
			{
				final Interval block = Intervals.createMinMax( x, 0, z, x + 4, 10, z + 3 );

				assertEquals(
						ViewUtil.overlaps( Intervals.expand( block, 2 ), imageBounds ),
						OverlappingViews.findOverlappingViews( data, Arrays.asList( ORDINARY ), registrations, block, 2 ).contains( ORDINARY ), block.toString() );
			}
	}

	/**
	 * {@code fusion --coverageMasks} (the renamed {@code --masks}) paints where the views have data: for the sheared
	 * view its footprint and not the padding of its canvas.
	 */
	@Test
	public void coverageMasksPaintTheFootprint() throws Exception
	{
		final File container = tempDir.resolve( "coverage.zarr" ).toFile();

		StringBuilder output = new StringBuilder();
		assertEquals( 0, run( new CreateFusionContainer(), output,
				"-x", xml.toString(), "-o", container.getAbsolutePath(), "-s", "ZARR2", "-d", "UINT8", "--minIntensity", "0", "--maxIntensity", "255",
				"--blockSize", "32,32,32", "-ds", "1,1,1", "-ds", "2,2,2" ), output.toString() );

		// the old names are gone, there is no alias
		output = new StringBuilder();
		assertNotEquals( 0, run( new SparkFusion(), output, "-o", container.getAbsolutePath(), "-s", "ZARR2", "--masks", "--localSparkBindAddress" ) );
		assertTrue( output.toString().contains( "Unknown option: '--masks'" ), output.toString() );

		output = new StringBuilder();
		assertNotEquals( 0, run( new SparkFusion(), output, "-o", container.getAbsolutePath(), "-s", "ZARR2", "--coverageMasks", "--maskOffset", "1,1,1", "--localSparkBindAddress" ) );
		assertTrue( output.toString().contains( "Unknown option" ) && output.toString().contains( "--maskOffset" ), output.toString() );

		output = new StringBuilder();
		assertEquals( 0, run( new SparkFusion(), output, "-o", container.getAbsolutePath(), "-s", "ZARR2", "--coverageMasks", "--coverageMaskOffset", "0,0,0", "--localSparkBindAddress" ), output.toString() );
		assertTrue( output.toString().contains( "Creating coverage masks for 2 views of this 3D volume" ), output.toString() );

		try ( N5Reader reader = URITools.instantiateN5Reader( StorageFormat.ZARR2, container.toURI() ) )
		{
			final long[] min = reader.getAttribute( "/", "Bigstitcher-Spark/Boundingbox_min", long[].class );
			final long[] max = reader.getAttribute( "/", "Bigstitcher-Spark/Boundingbox_max", long[].class );

			// the fused volume is the box around the extents of the two views, not around the canvas
			final double[] lo = worldOfShearedRawPixel( 0, 0, 0 );
			final double[] hi = worldOfShearedRawPixel( 47, 39, 9 );
			assertEquals( lo[ 0 ], min[ 0 ], 1.5 );
			assertEquals( hi[ 0 ], max[ 0 ], 1.5 );

			final RandomAccessibleInterval< UnsignedByteType > mask = N5Utils.open( reader, "/0" );

			// OME-Zarr is 5D and starts at 0: world position - min of the bounding box
			final long[][] dataOfShearedView = new long[][] { { 20, 15, 4 }, { 3, 30, 0 }, { 44, 5, 8 }, { 40, 20, 2 }, { 5, 20, 8 } };

			for ( final long[] p : dataOfShearedView )
			{
				final double[] w = worldOfShearedRawPixel( p[ 0 ], p[ 1 ], p[ 2 ] );
				assertEquals( 255, mask.getAt( Math.round( w[ 0 ] ) - min[ 0 ], Math.round( w[ 1 ] ) - min[ 1 ], Math.round( w[ 2 ] ) - min[ 2 ], 0, 0 ).get(), Arrays.toString( p ) );
			}

			// in the padding of the canvas of the sheared view (raw x beyond the stack), where the ordinary view has no
			// data either (it ends at world x = 10 + 47)
			final double[][] paddingOfShearedView = new double[][] { { 100, 15, 0 }, { 130, 30, 1 }, { 75, 5, 0 }, { 120, 20, 2 }, { -40, 20, 9 }, { -90, 20, 9 } };

			for ( final double[] p : paddingOfShearedView )
			{
				final double[] w = worldOfShearedRawPixel( p[ 0 ], p[ 1 ], p[ 2 ] );

				// (inside the canvas, whose image box was painted before)
				final double canvasX = p[ 0 ] + 12 * p[ 2 ];
				assertTrue( canvasX >= 0 && canvasX <= CANVAS_WIDTH - 1, Arrays.toString( p ) );

				if ( p[ 2 ] == 9 && w[ 0 ] >= 10 && w[ 0 ] <= 57 )
					continue;

				assertEquals( 0, mask.getAt( Math.round( w[ 0 ] ) - min[ 0 ], Math.round( w[ 1 ] ) - min[ 1 ], Math.round( w[ 2 ] ) - min[ 2 ], 0, 0 ).get(), Arrays.toString( p ) );
			}

			// the ordinary view: its image box, e.g. its pixel (40, 20, 7) at world (50, 16, 20), where the sheared view has none
			final double[] t = ShearTestData.translation( 1 );
			assertEquals( 255, mask.getAt( Math.round( 40 + t[ 0 ] ) - min[ 0 ], Math.round( 20 + t[ 1 ] ) - min[ 1 ], Math.round( CAL_Z * 7 + t[ 2 ] ) - min[ 2 ], 0, 0 ).get() );
		}
	}

	/**
	 * screenshot: the display range of the sheared view comes from the pixels of its footprint (every raw pixel of the
	 * fixture is at least 1, the padding of the canvas is 0 and more than two thirds of the image), and the command
	 * renders the dataset.
	 */
	@Test
	public void screenshotOfAShearedView() throws Exception
	{
		try ( final HeadlessBdvRenderer renderer = new HeadlessBdvRenderer( data, 2, null ) )
		{
			renderer.setTimepointIndex( 0 );

			final double[] sheared = renderer.estimateDisplayRange( 0, 0, 0.001, 0.999, 1_000_000 );
			final double[] ordinary = renderer.estimateDisplayRange( 1, 0, 0.001, 0.999, 1_000_000 );

			// the percentiles of values spread over 1 ... 32767: without the padding
			assertTrue( sheared[ 0 ] >= 1 && sheared[ 0 ] < 200, Arrays.toString( sheared ) );
			assertTrue( sheared[ 1 ] > 32000, Arrays.toString( sheared ) );
			assertTrue( ordinary[ 0 ] >= 1 && ordinary[ 0 ] < 200 && ordinary[ 1 ] > 32000, Arrays.toString( ordinary ) );

			// inside a box in the world that is mostly padding of the canvas
			final double[] corner = worldOfShearedRawPixel( 60, 0, 0 );
			final double[] inBox = renderer.estimateDisplayRange( 0, 0, 0.001, 0.999, 1_000_000, new FinalRealInterval( new double[] { corner[ 0 ] - 50, 0, 0 }, new double[] { corner[ 0 ] + 90, 39, 10 } ) );
			assertTrue( inBox[ 0 ] >= 1, Arrays.toString( inBox ) );
		}

		// the box of the sheared view in the world is the box around its footprint
		final RealInterval box = Screenshot.registeredBox( data, SHEARED );
		final double[] lo = worldOfShearedRawPixel( 0, 0, 0 );
		final double[] hi = worldOfShearedRawPixel( 47, 39, 9 );

		for ( int d = 0; d < 3; ++d )
		{
			assertEquals( lo[ d ], box.realMin( d ), 1e-9 );
			assertEquals( hi[ d ], box.realMax( d ), 1e-9 );
		}

		final File dir = tempDir.resolve( "shots" ).toFile();
		final StringBuilder output = new StringBuilder();

		assertEquals( 0, run( new Screenshot(), output, "-x", xml.toString(), "-o", dir.getAbsolutePath(), "--overview", "--pairs", "overlapping", "--planes", "xy,xz", "--render", "slice", "--width", "200" ), output.toString() );

		final String[] pngs = dir.list( ( d, n ) -> n.endsWith( ".png" ) );
		assertNotNull( pngs );
		assertTrue( pngs.length >= 4, Arrays.toString( pngs ) );
		assertTrue( output.toString().contains( "1 overlapping pair(s) among the 2 selected views" ), output.toString() );
	}
}

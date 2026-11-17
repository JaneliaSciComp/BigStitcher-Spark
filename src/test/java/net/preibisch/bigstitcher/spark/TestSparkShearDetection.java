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
import static org.junit.jupiter.api.Assertions.assertTrue;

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
import java.util.concurrent.ExecutorService;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import mpicbg.spim.data.sequence.ViewDescription;
import mpicbg.spim.data.sequence.ViewId;
import net.imglib2.FinalInterval;
import net.imglib2.Interval;
import net.imglib2.RandomAccessibleInterval;
import net.imglib2.img.cell.AbstractCellImg;
import net.imglib2.realtransform.AffineTransform3D;
import net.imglib2.util.Intervals;
import net.imglib2.util.Util;
import net.preibisch.bigstitcher.spark.util.ViewUtil;
import net.preibisch.bigstitcher.spark.util.ViewUtil.PrefetchPixel;
import net.preibisch.legacy.registration.bead.laplace.LaPlaceFunctions;
import net.preibisch.mvrecon.Threads;
import net.preibisch.mvrecon.fiji.plugin.Filter_Detections;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.fiji.spimdata.XmlIoSpimData2;
import net.preibisch.mvrecon.fiji.spimdata.imgloaders.shear.ShearViewerImgLoader;
import net.preibisch.mvrecon.fiji.spimdata.imgloaders.shear.ShearViewerSetupImgLoader;
import net.preibisch.mvrecon.fiji.spimdata.interestpoints.InterestPoint;
import net.preibisch.mvrecon.fiji.spimdata.shear.ShearGeometry;
import net.preibisch.mvrecon.process.downsampling.DownsampleTools;
import net.preibisch.mvrecon.process.interestpointdetection.NoiseFloor;
import net.preibisch.mvrecon.process.interestpointdetection.OverlappingRegions;
import net.preibisch.mvrecon.process.interestpointdetection.methods.dog.DoG;
import net.preibisch.mvrecon.process.interestpointdetection.methods.dog.DoGParameters;
import net.preibisch.mvrecon.process.interestpointdetection.methods.scalespace.ScaleSpace;
import net.preibisch.mvrecon.process.interestpointdetection.methods.scalespace.ScaleSpaceDetectionParameters;
import net.preibisch.mvrecon.process.validregion.BinaryMask;
import net.preibisch.mvrecon.process.validregion.ValidRegion;

/**
 * {@code detect-interestpoints} on sheared (stage-scanned) views: three tiles that are cut out of one ground truth of
 * beads, two of them recorded with a shear of 3.3 px per plane along x, the third one an ordinary stack. The image of a
 * sheared view is its canvas (165 px wide, the raw stack of 96 px shifted by 3 px per plane and padded with zeros), of
 * which the raw stack is 58%. The command finds what multiview-reconstruction's own detections ({@code DoG},
 * {@code ScaleSpace}) find in the same views, nothing next to the padding, creates no task for a block of padding,
 * shares {@code --maxSpots} by the valid pixels of a region and prefetches the blocks of the raw stacks.
 */
public class TestSparkShearDetection
{
	static final ViewId TILE0 = new ViewId( 0, 0 );
	static final ViewId TILE1 = new ViewId( 0, 1 );
	static final ViewId ORDINARY = new ViewId( 0, 2 );

	static final long[] SIZE = new long[] { 96, 64, 24 };
	static final double SHEAR_X = 3.3;
	static final long[] CANVAS = new long[] { 96 + 3 * 23, 64, 24 };

	/**
	 * where the tiles lie in the ground truth: the two sheared ones side by side along the sheared axis (36 px of
	 * overlap), the ordinary one below the first (14 px of overlap)
	 */
	static final long[][] OFFSETS = new long[][] { { 0, 0, 0 }, { 60, 6, 0 }, { 0, 50, 0 } };

	// voxel size 0.2 x 0.2 x 0.5: the calibration scales z by 2.5
	static final double CAL_Z = 2.5;

	static final double SIGMA = 1.8;
	static final double THRESHOLD = 0.02;
	static final double MIN = 0;
	static final double MAX = 1200;

	static final long[] FULL = new long[] { 1, 1, 1 };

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

		data = ShearTestData.shearedDataset( tempDir, new long[][] { SIZE, SIZE, SIZE }, new double[][] { voxel, voxel, voxel }, new int[] { 0 }, shear,
				new int[][] { { 1, 1, 1 }, { 2, 2, 1 } }, ShearTestData.tilesOfBeads( OFFSETS, shear ), ShearTestData.translationsOfTiles( OFFSETS, CAL_Z ) );
		xml = ShearTestData.shearedXml( tempDir );

		assertArrayEquals( CANVAS, data.getSequenceDescription().getViewSetups().get( 0 ).getSize().dimensionsAsLongArray() );
		assertArrayEquals( CANVAS, data.getSequenceDescription().getViewSetups().get( 1 ).getSize().dimensionsAsLongArray() );
		assertArrayEquals( SIZE, data.getSequenceDescription().getViewSetups().get( 2 ).getSize().dimensionsAsLongArray() );
	}

	SpimData2 load() throws Exception
	{
		return new XmlIoSpimData2().load( xml.toUri() );
	}

	/** the arguments of a detection at full resolution */
	String[] args( final String label, final String... more )
	{
		final List< String > args = new ArrayList<>( Arrays.asList(
				"-x", xml.toString(), "-l", label, "-s", String.valueOf( SIGMA ), "-i0", String.valueOf( MIN ), "-i1", String.valueOf( MAX ), "--localSparkBindAddress" ) );
		args.addAll( Arrays.asList( more ) );

		if ( !args.contains( "--noiseFactor" ) )
			args.addAll( Arrays.asList( "-t", String.valueOf( THRESHOLD ) ) );

		if ( !args.contains( "-dsxy" ) )
			args.addAll( Arrays.asList( "-dsxy", "1" ) );

		return args.toArray( new String[ 0 ] );
	}

	static String[] join( final String[] a, final String... b )
	{
		final String[] joined = Arrays.copyOf( a, a.length + b.length );
		System.arraycopy( b, 0, joined, a.length, b.length );

		return joined;
	}

	static List< InterestPoint > points( final SpimData2 data, final ViewId view, final String label )
	{
		final List< InterestPoint > points = new ArrayList<>( data.getViewInterestPoints().getViewInterestPointLists( view ).getInterestPointList( label ).getInterestPointsCopy().values() );
		points.sort( ( a, b ) -> Integer.compare( a.getId(), b.getId() ) );

		return points;
	}

	static ViewDescription vd( final SpimData2 data, final ViewId view )
	{
		return data.getSequenceDescription().getViewDescription( view );
	}

	/** the detection of multiview-reconstruction's driver in one view */
	static List< InterestPoint > driver( final SpimData2 data, final ViewId view, final boolean scaleSpace, final long[] downsampling, final double threshold )
	{
		if ( scaleSpace )
		{
			final ScaleSpaceDetectionParameters p = new ScaleSpaceDetectionParameters( Collections.singletonList( vd( data, view ) ), data.getSequenceDescription().getImgLoader() );

			p.downsampling = downsampling;
			p.minIntensity = MIN;
			p.maxIntensity = MAX;
			p.scaleSpace.sigmaMin = SIGMA;
			p.scaleSpace.threshold = threshold;
			p.scaleSpace.octaves = 2;

			return ScaleSpace.findInterestPoints( p ).get( view );
		}
		else
		{
			final DoGParameters p = new DoGParameters( Collections.singletonList( vd( data, view ) ), data.getSequenceDescription().getImgLoader(), SIGMA, threshold );

			p.downsampling = downsampling;
			p.localization = 1;
			p.minIntensity = MIN;
			p.maxIntensity = MAX;

			return DoG.findInterestPoints( p ).get( view );
		}
	}

	/** the valid region of a view as the detection opens it at a downsampling */
	static ValidRegion validRegion( final SpimData2 data, final ViewId view, final long[] downsampling )
	{
		return ValidRegion.of( vd( data, view ), DownsampleTools.openAndDownsampleDetailed( data.getSequenceDescription().getImgLoader(), view, downsampling, true ) );
	}

	static double distance( final InterestPoint a, final InterestPoint b )
	{
		double sum = 0;

		for ( int d = 0; d < 3; ++d )
			sum += ( a.getL()[ d ] - b.getL()[ d ] ) * ( a.getL()[ d ] - b.getL()[ d ] );

		return Math.sqrt( sum );
	}

	static InterestPoint nearest( final List< InterestPoint > points, final InterestPoint p )
	{
		InterestPoint best = null;

		for ( final InterestPoint q : points )
			if ( best == null || distance( q, p ) < distance( best, p ) )
				best = q;

		return best;
	}

	/** how far a position is from the nearest face between two blocks of the grid of an interval, in pixels */
	static double distanceToBlockFace( final double[] l, final Interval interval, final int[] blockSize )
	{
		double distance = Double.MAX_VALUE;

		for ( int d = 0; d < 3; ++d )
			for ( long face = interval.min( d ) + blockSize[ d ]; face <= interval.max( d ); face += blockSize[ d ] )
				distance = Math.min( distance, Math.abs( l[ d ] - ( face - 0.5 ) ) );

		return distance;
	}

	/** how far inside an interval a position is (negative outside), in pixels */
	static double depth( final double[] l, final Interval interval )
	{
		double depth = Double.MAX_VALUE;

		for ( int d = 0; d < 3; ++d )
			depth = Math.min( depth, Math.min( l[ d ] - interval.min( d ), interval.max( d ) - l[ d ] ) );

		return depth;
	}

	static long[] pixel( final InterestPoint p )
	{
		return new long[] { Math.round( p.getL()[ 0 ] ), Math.round( p.getL()[ 1 ] ), Math.round( p.getL()[ 2 ] ) };
	}

	/** the number of valid pixels of an interval, pixel by pixel */
	static long countValid( final ValidRegion valid, final Interval interval )
	{
		long n = 0;

		for ( long z = interval.min( 2 ); z <= interval.max( 2 ); ++z )
			for ( long y = interval.min( 1 ); y <= interval.max( 1 ); ++y )
				for ( long x = interval.min( 0 ); x <= interval.max( 0 ); ++x )
					if ( valid.isValid( new long[] { x, y, z } ) )
						++n;

		return n;
	}

	/** every point of a list lies on a pixel of the footprint of a sheared view whose direct neighbours hold raw pixels as well */
	static void assertInsideFootprint( final List< InterestPoint > points, final ValidRegion valid, final String name )
	{
		for ( final InterestPoint p : points )
		{
			final long[] pixel = pixel( p );

			assertTrue( valid.isValidAround( pixel, 1 ), name + ": a point next to the padding " + Arrays.toString( p.getL() ) );

			// plane z has its data at x = 3 z ... 3 z + 95
			assertTrue( pixel[ 0 ] > 3 * pixel[ 2 ] && pixel[ 0 ] < 3 * pixel[ 2 ] + 95, name + ": a point in the padding " + Arrays.toString( p.getL() ) );
		}
	}

	/**
	 * The points of a detection in blocks against the points of the driver for the whole view: every point is a point of
	 * the driver, and the driver has no further points inside the given regions than those along the faces between two
	 * blocks and on the outermost pixels of a region (which a Difference-of-Gaussian in blocks loses in an ordinary
	 * view as well: the peak search skips the outermost pixel of a block).
	 *
	 * @return the number of points of the driver that are missing
	 */
	static int assertPointsOfDriver( final List< InterestPoint > points, final List< InterestPoint > expected, final List< Interval > regions, final int[] blockSize, final String name )
	{
		for ( final InterestPoint p : points )
			assertTrue( distance( p, nearest( expected, p ) ) < 1e-4, name + ": a point that the driver does not have " + Arrays.toString( p.getL() ) );

		int lost = 0;

		for ( final InterestPoint q : expected )
		{
			if ( !points.isEmpty() && distance( nearest( points, q ), q ) < 1e-4 )
				continue;

			++lost;

			for ( final Interval region : regions )
				assertFalse( depth( q.getL(), region ) > 2.0 && distanceToBlockFace( q.getL(), region, blockSize ) > 2.0,
						name + ": the point " + Arrays.toString( q.getL() ) + " of the driver is missing, it lies inside " + Intervals.toString( region ) + " and at no face between blocks" );
		}

		return lost;
	}

	/**
	 * DoG and scale space at full resolution, in blocks and in one block per view: the points are those of
	 * multiview-reconstruction's drivers (which detect a view as a whole): with one block the same points, with
	 * blocks every point is a point of the driver and the driver has no other points than those along the faces between
	 * two blocks (which a detection in blocks loses in an ordinary view as well; the scale space loses none). No point
	 * lies next to the padding of the canvas, and the blocks in the padding get no task.
	 */
	@Test
	public void pointsOfTheDrivers() throws Exception
	{
		final Interval canvas = new FinalInterval( CANVAS );

		for ( final boolean scaleSpace : new boolean[] { false, true } )
		{
			// the Difference-of-Gaussian in both sheared tiles, the scale space (which takes longer) in the first
			final String name = scaleSpace ? "scale space" : "DoG";
			final ViewId[] views = scaleSpace ? new ViewId[] { TILE0 } : new ViewId[] { TILE0, TILE1 };
			final String[] method = scaleSpace ? new String[] { "-vi", "0,0", "--method", "SCALE_SPACE", "--octaves", "2" } : new String[] { "-vi", "0,0", "-vi", "0,1" };
			final int[] blockSize = scaleSpace ? new int[] { 64, 64, 8 } : new int[] { 32, 32, 8 };

			// the blocks of the canvas that hold no raw pixel: plane z has its data at x = 3 z ... 3 z + 95
			int padding = 0, blocks = 0;

			for ( long z = 0; z < CANVAS[ 2 ]; z += blockSize[ 2 ] )
				for ( long y = 0; y < CANVAS[ 1 ]; y += blockSize[ 1 ] )
					for ( long x = 0; x < CANVAS[ 0 ]; x += blockSize[ 0 ] )
					{
						final long x1 = Math.min( x + blockSize[ 0 ], CANVAS[ 0 ] ) - 1, z1 = Math.min( z + blockSize[ 2 ], CANVAS[ 2 ] ) - 1;

						++blocks;

						if ( x1 < 3 * z || x > 3 * z1 + 95 )
							++padding;
					}

			assertEquals( scaleSpace ? 9 : 36, blocks );
			assertEquals( scaleSpace ? 1 : 8, padding );

			// in blocks
			StringBuilder output = new StringBuilder();
			assertEquals( 0, TestShearedViews.run( new SparkInterestPointDetection(), output, args( "blocks", join( method, "--blockSize", blockSize[ 0 ] + "," + blockSize[ 1 ] + "," + blockSize[ 2 ] ) ) ), name );

			assertTrue( output.toString().contains( "tpId=0 setupId=0 is detected inside its valid region only" ), name );
			assertTrue( output.toString().contains( "tpId=0 setupId=0: " + padding + " of the " + blocks + " blocks of" ), name );
			assertTrue( output.toString().contains( "Total number of jobs for interest point detection: " + views.length * ( blocks - padding ) + " (" + views.length * padding + " blocks without a valid pixel dropped, in the padding of the images of " + views.length + " sheared view(s))" ), name );

			// one block per view (for the scale space the blocks give the points of the driver already)
			if ( !scaleSpace )
			{
				output = new StringBuilder();
				assertEquals( 0, TestShearedViews.run( new SparkInterestPointDetection(), output, args( "whole", method ) ), name );
				assertTrue( output.toString().contains( "Total number of jobs for interest point detection: 2 (0 blocks without a valid pixel dropped" ), name );
			}

			final SpimData2 result = load();

			assertFalse( result.getViewInterestPoints().getViewInterestPointLists( ORDINARY ).contains( "blocks" ) );

			for ( final ViewId view : views )
			{
				final List< InterestPoint > expected = driver( data, view, scaleSpace, FULL, THRESHOLD );
				final ValidRegion valid = validRegion( data, view, FULL );

				assertFalse( valid.isEverything() );
				assertTrue( expected.size() > 60, name + ": points of the driver " + expected.size() );

				// the points of the driver (the store keeps positions as float): of one block, for the scale space of the blocks
				final List< InterestPoint > whole = points( result, view, scaleSpace ? "blocks" : "whole" );
				double maxDistance = 0;

				assertEquals( expected.size(), whole.size(), name + ", view setup " + view.getViewSetupId() );

				for ( final InterestPoint p : whole )
				{
					final InterestPoint q = nearest( expected, p );

					maxDistance = Math.max( maxDistance, distance( p, q ) );

					assertEquals( q.getResponse(), p.getResponse(), 0.0, name + ": response" );
					assertEquals( q.getSigma(), p.getSigma(), 0.0, name + ": sigma" );
					assertEquals( q.getIntensity(), p.getIntensity(), 0.0, name + ": intensity" );
				}

				assertTrue( maxDistance < 1e-4, name + ": positions differ by " + maxDistance );
				assertInsideFootprint( whole, valid, name );

				System.out.println( name + ", view setup " + view.getViewSetupId() + ( scaleSpace ? ", blocks of 64x64x8: " : ", one block: " ) + whole.size() + " points, those of the driver (positions within " + maxDistance +
						" px, response, sigma and intensity identical)" );

				// DoG in blocks: points of the driver, and all of them but those at the faces between blocks
				if ( !scaleSpace )
				{
					final List< InterestPoint > inBlocks = points( result, view, "blocks" );
					final int lost = assertPointsOfDriver( inBlocks, expected, Collections.singletonList( canvas ), blockSize, name + ", blocks" );

					assertInsideFootprint( inBlocks, valid, name );
					assertTrue( inBlocks.size() > 0.6 * expected.size(), name + ", blocks: " + inBlocks.size() + " of " + expected.size() );

					System.out.println( name + ", view setup " + view.getViewSetupId() + ", blocks of 32x32x8: " + inBlocks.size() + " points, all of them points of the driver, which has " + expected.size() + ": " + lost + " lost, all at the faces between blocks" );
				}
			}
		}
	}

	/**
	 * {@code --maxSpots}: the brightest points of a view. {@code --overlappingOnly}: the regions are those of
	 * multiview-reconstruction's {@code OverlappingRegions}, for a sheared view the box around the footprint of the
	 * partner in its canvas (which is most of the canvas for a neighbour along the sheared axis); the points are the
	 * points of the driver inside the regions, none in the padding. {@code --maxSpotsPerOverlap}: a region gets the
	 * share of {@code --maxSpots} that its valid pixels have of the valid pixels of the largest region, not the share
	 * of its box.
	 */
	@Test
	public void maxSpotsAndOverlappingRegions() throws Exception
	{
		final ViewId[] views = new ViewId[] { TILE0, TILE1, ORDINARY };
		final Map< ViewId, List< InterestPoint > > expected = new HashMap<>();

		for ( final ViewId view : views )
			expected.put( view, driver( data, view, false, FULL, THRESHOLD ) );

		//
		// --maxSpots: the brightest points of the view (one block: the points of the driver)
		//
		StringBuilder output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SparkInterestPointDetection(), output, args( "brightest", "-vi", "0,0", "--maxSpots", "10" ) ) );

		final List< InterestPoint > byIntensity = new ArrayList<>( expected.get( TILE0 ) );
		byIntensity.sort( ( a, b ) -> Float.compare( b.getIntensity(), a.getIntensity() ) );

		final List< InterestPoint > brightest = points( load(), TILE0, "brightest" );

		assertEquals( 10, brightest.size() );
		assertTrue( byIntensity.get( 9 ).getIntensity() > byIntensity.get( 10 ).getIntensity() );

		for ( final InterestPoint p : brightest )
			assertTrue( byIntensity.subList( 0, 10 ).stream().anyMatch( q -> distance( p, q ) < 1e-4 ), "not one of the 10 brightest points: " + Arrays.toString( p.getL() ) );

		//
		// the regions: every partner's footprint as a box in the image of the view
		//
		final Map< ViewId, List< Interval > > regions = new HashMap<>();
		final Map< ViewId, ValidRegion > valid = new HashMap<>();

		for ( final ViewId view : views )
		{
			final DownsampleTools.Opened opened = DownsampleTools.openAndDownsampleDetailed( data.getSequenceDescription().getImgLoader(), view, FULL, true );
			final List< Interval > list = new ArrayList<>();

			for ( final ViewId partner : views )
				if ( !partner.equals( view ) )
					list.add( OverlappingRegions.intersection( data, view, partner, new FinalInterval( opened.img ), opened.mipmapTransform ) );

			regions.put( view, list );
			valid.put( view, ValidRegion.of( vd( data, view ), opened ) );
		}

		// of the first sheared tile: its neighbour along the sheared axis covers the canvas from x = 60 on, the ordinary tile its lower 14 rows
		assertTrue( Intervals.equals( Intervals.createMinMax( 60, 6, 0, 164, 63, 23 ), regions.get( TILE0 ).get( 0 ) ), Intervals.toString( regions.get( TILE0 ).get( 0 ) ) );
		assertTrue( Intervals.equals( Intervals.createMinMax( 0, 50, 0, 95, 63, 23 ), regions.get( TILE0 ).get( 1 ) ), Intervals.toString( regions.get( TILE0 ).get( 1 ) ) );

		// the size of a region is the number of its valid pixels
		long largest = 0, largestBox = 0;

		for ( final ViewId view : views )
			for ( final Interval region : regions.get( view ) )
			{
				final long size = SparkInterestPointDetection.regionSize( valid.get( view ).isEverything() ? null : valid.get( view ), region );

				assertEquals( countValid( valid.get( view ), region ), size, Intervals.toString( region ) );
				assertEquals( valid.get( view ).isEverything(), size == Intervals.numElements( region ) );

				largest = Math.max( largest, size );
				largestBox = Math.max( largestBox, Intervals.numElements( region ) );
			}

		// per plane the first tile has 3 z + 36 pixels in the box of its neighbour (z < 20) or all 96, in 58 rows
		assertEquals( 58 * ( 1290 + 4 * 96 ), SparkInterestPointDetection.regionSize( valid.get( TILE0 ), regions.get( TILE0 ).get( 0 ) ) );
		assertEquals( 58 * ( 1290 + 4 * 96 ), largest );

		//
		// --overlappingOnly, in blocks
		//
		final int[] blockSize = new int[] { 32, 32, 8 };

		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SparkInterestPointDetection(), output, args( "overlap", "--overlappingOnly", "--blockSize", "32,32,8" ) ) );

		assertTrue( output.toString().contains( "Overlapping regions: 6 (0 inside another one dropped)" ), output.toString() );
		assertTrue( number( output.toString(), "\\((\\d+) blocks without a valid pixel dropped, in the padding of the images of 2 sheared view\\(s\\)\\)" ) > 0 );

		SpimData2 result = load();

		for ( final ViewId view : views )
		{
			final List< InterestPoint > points = points( result, view, "overlap" );
			final int lost = assertPointsOfDriver( points, inside( expected.get( view ), regions.get( view ), 0 ), regions.get( view ), blockSize, "overlappingOnly, view setup " + view.getViewSetupId() );

			assertTrue( points.size() > 10 && points.size() < expected.get( view ).size(), "view setup " + view.getViewSetupId() + ": " + points.size() + " of " + expected.get( view ).size() );

			for ( final InterestPoint p : points )
				assertTrue( regions.get( view ).stream().anyMatch( region -> depth( p.getL(), region ) > -0.5 ), "a point outside the regions: " + Arrays.toString( p.getL() ) );

			if ( !valid.get( view ).isEverything() )
				assertInsideFootprint( points, valid.get( view ), "overlappingOnly" );

			System.out.println( "overlappingOnly, view setup " + view.getViewSetupId() + ": " + points.size() + " of the " + expected.get( view ).size() + " points of the view, " + lost + " inside the regions lost at faces of blocks and regions" );
		}

		//
		// --maxSpotsPerOverlap: the share of a region
		//
		final int maxSpots = 30;

		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SparkInterestPointDetection(), output, args( "quota", "--overlappingOnly", "--blockSize", "32,32,8", "--maxSpots", String.valueOf( maxSpots ), "--maxSpotsPerOverlap" ) ) );

		result = load();

		boolean differsFromBox = false;

		for ( final ViewId view : views )
		{
			int sum = 0;

			for ( final Interval region : regions.get( view ) )
			{
				final long limit = Math.round( maxSpots * ( ( double ) countValid( valid.get( view ), region ) / largest ) );
				final long limitOfBox = Math.round( maxSpots * ( ( double ) Intervals.numElements( region ) / largestBox ) );

				differsFromBox |= limit != limitOfBox;

				final Matcher m = Pattern.compile( "[fF]iltered interval \\(limit=(\\d+)\\) " + Pattern.quote( Util.printInterval( region ) + " (tpId=0 setupId=" + view.getViewSetupId() + "): " ) + "(\\d+)" ).matcher( output.toString() );

				assertTrue( m.find(), "the limit of " + Intervals.toString( region ) + " of view setup " + view.getViewSetupId() );
				assertEquals( limit, Long.parseLong( m.group( 1 ) ), Intervals.toString( region ) + " of view setup " + view.getViewSetupId() );

				sum += Math.min( limit, Long.parseLong( m.group( 2 ) ) );
			}

			final List< InterestPoint > points = points( result, view, "quota" );

			// the regions of a view overlap each other: a point that both kept counts once
			assertTrue( points.size() <= sum && points.size() >= sum - 5, "view setup " + view.getViewSetupId() + ": " + points.size() + " points, the regions kept " + sum );
		}

		assertTrue( differsFromBox, "the fixture has a region whose share differs from the share of its box" );
	}

	/**
	 * A pyramid level and {@code --prefetch}: at half the resolution the level (2,2,1) is read, whose canvas has its own
	 * integer shear (2 px per plane); the points are those of the driver. The blocks that are prefetched are blocks of
	 * the raw stack below the canvas: exactly those that hold a raw pixel which the loader places within reach of the
	 * block, none for the padding. For the fusion the same, for the level the fusion opens.
	 */
	@Test
	public void levelsAndPrefetch() throws Exception
	{
		final long[] half = new long[] { 2, 2, 1 };

		final StringBuilder output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SparkInterestPointDetection(), output, args( "half", "-vi", "0,0", "-dsxy", "2", "--prefetch" ) ) );

		// the level as multiview-reconstruction opens it, also through the method of the command
		final DownsampleTools.Opened opened = SparkInterestPointDetection.openAndDownsample( data.getSequenceDescription().getImgLoader(), TILE0, half, true );
		final ShearViewerSetupImgLoader< ?, ? > setupLoader = ( ( ShearViewerImgLoader ) data.getSequenceDescription().getImgLoader() ).getSetupImgLoader( 0 );

		assertEquals( 1, opened.level );
		assertArrayEquals( new int[] { 0, 0, 0 }, opened.halvings );
		assertArrayEquals( new long[] { 48 + 2 * 23, 32, 24 }, opened.img.dimensionsAsLongArray() );
		assertArrayEquals( new long[] { 2, 0 }, setupLoader.getLevelGeometry( 1 ).integerShear() );

		final List< InterestPoint > expected = driver( data, TILE0, false, half, THRESHOLD );
		final List< InterestPoint > points = points( load(), TILE0, "half" );

		assertTrue( expected.size() > 20, "points of the driver: " + expected.size() );
		assertEquals( expected.size(), points.size() );

		for ( final InterestPoint p : points )
		{
			final InterestPoint q = nearest( expected, p );

			assertTrue( distance( p, q ) < 1e-4 );
			assertEquals( q.getResponse(), p.getResponse(), 0.0 );
		}

		// one block for the view, with the halo of the Gaussians: every block of the raw level (48 x 32 x 24 in blocks of 32 x 32 x 8)
		assertTrue( output.toString().contains( "Prefetching 6 blocks for tpId=0 setupId=0" ), output.toString() );

		//
		// the blocks of a part of the canvas, level 0 and level 1: blocks of the raw image, those with a pixel in reach
		//
		for ( int level = 0; level < 2; ++level )
		{
			final DownsampleTools.Opened o = SparkInterestPointDetection.openAndDownsample( data.getSequenceDescription().getImgLoader(), TILE0, level == 0 ? FULL : half, true );
			final ShearGeometry.Level geometry = setupLoader.getLevelGeometry( level );
			final long[] raw = geometry.rawSize();
			final int expand = 3;

			// a block of the opened image (the canvas of the level) that lies partly in the padding, and one that lies in it entirely
			final Interval partly = level == 0 ? Intervals.createMinMax( 100, 8, 2, 131, 39, 9 ) : Intervals.createMinMax( 50, 4, 2, 65, 19, 9 );
			final Interval inPadding = level == 0 ? Intervals.createMinMax( 140, 8, 0, 164, 39, 5 ) : Intervals.createMinMax( 70, 4, 0, 93, 19, 5 );

			final List< PrefetchPixel< ? > > cells = ViewUtil.findOverlappingBlocks( data, TILE0, partly, o.mipmapTransform.inverse(), expand, o.level );

			// the raw pixels that lie within the block, expanded, where the loader places them in the canvas
			final Interval reach = Intervals.expand( partly, expand );
			final Set< String > needed = new HashSet<>();

			for ( long z = 0; z < raw[ 2 ]; ++z )
				for ( long y = 0; y < raw[ 1 ]; ++y )
					for ( long x = 0; x < raw[ 0 ]; ++x )
						if ( Intervals.contains( reach, new net.imglib2.Point( x + geometry.planeOffset( 0, z ), y + geometry.planeOffset( 1, z ), z ) ) )
							needed.add( Arrays.toString( new long[] { x / 32 * 32, y / 32 * 32, z / 8 * 8 } ) );

			final Set< String > prefetched = new HashSet<>();

			for ( final PrefetchPixel< ? > cell : cells )
			{
				// a cell of the raw image of the level, not of the canvas
				assertTrue( cell.image() instanceof AbstractCellImg );
				assertArrayEquals( raw, ( ( RandomAccessibleInterval< ? > ) cell.image() ).dimensionsAsLongArray() );
				assertTrue( prefetched.add( Arrays.toString( cell.position() ) ) );

				// reading it works
				cell.call();
			}

			assertEquals( needed, prefetched, "level " + level );
			assertTrue( prefetched.size() > 0 && prefetched.size() < ( level == 0 ? 18 : 6 ), "level " + level + ": " + prefetched.size() );

			// nothing is read for a block in the padding
			assertTrue( ViewUtil.findOverlappingBlocks( data, TILE0, inPadding, o.mipmapTransform.inverse(), expand, o.level ).isEmpty(), "level " + level );

			System.out.println( "level " + level + ": " + prefetched.size() + " of " + ( level == 0 ? 18 : 6 ) + " blocks of the raw image are prefetched for " + Intervals.toString( partly ) + " of the canvas: " + prefetched );
		}

		//
		// for the fusion: the level the fusion opens, here level 0 for the registration and level 1 for half the resolution
		//
		for ( int level = 0; level < 2; ++level )
		{
			final AffineTransform3D model = data.getViewRegistrations().getViewRegistration( TILE0 ).getModel().copy();

			if ( level == 1 )
				model.preConcatenate( new net.imglib2.realtransform.Scale3D( 0.5, 0.5, 0.5 ) );

			final ShearGeometry.Level geometry = setupLoader.getLevelGeometry( level );
			final AffineTransform3D levelToWorld = model.copy().concatenate( setupLoader.getMipmapTransforms()[ level ] );
			final long[] raw = geometry.rawSize();

			// a block in the world that the canvas reaches where it is padding (beyond the first planes of the stack), and one at the stack
			final double[] inPadding = new double[ 3 ], atStack = new double[ 3 ];
			levelToWorld.apply( new double[] { geometry.canvasSize()[ 0 ] - 8, 12, 2 }, inPadding );
			levelToWorld.apply( new double[] { geometry.planeOffset( 0, 12 ) + raw[ 0 ] / 2, 12, 12 }, atStack );

			assertTrue( ViewUtil.findOverlappingBlocks( data, TILE0, block( inPadding, 4 ), model ).isEmpty(), "level " + level );

			final Interval block = block( atStack, 6 );
			final List< PrefetchPixel< ? > > cells = ViewUtil.findOverlappingBlocks( data, TILE0, block, model );
			final Set< String > prefetched = new HashSet<>();

			for ( final PrefetchPixel< ? > cell : cells )
			{
				assertArrayEquals( raw, ( ( RandomAccessibleInterval< ? > ) cell.image() ).dimensionsAsLongArray(), "the cells of the level the fusion opens, level " + level );
				prefetched.add( Arrays.toString( cell.position() ) );
			}

			// every block with a raw pixel inside the block in the world is there, and no block that is far from it
			final Set< String > needed = new HashSet<>(), near = new HashSet<>();
			final double[] w = new double[ 3 ];

			for ( long z = 0; z < raw[ 2 ]; ++z )
				for ( long y = 0; y < raw[ 1 ]; ++y )
					for ( long x = 0; x < raw[ 0 ]; ++x )
					{
						levelToWorld.apply( new double[] { x + geometry.planeOffset( 0, z ), y + geometry.planeOffset( 1, z ), z }, w );

						final String cell = Arrays.toString( new long[] { x / 32 * 32, y / 32 * 32, z / 8 * 8 } );

						if ( depth( w, block ) >= 0 )
							needed.add( cell );

						if ( depth( w, block ) >= -6 )
							near.add( cell );
					}

			assertTrue( prefetched.containsAll( needed ), "level " + level + ": " + prefetched + " of " + needed );
			assertTrue( near.containsAll( prefetched ), "level " + level + ": " + prefetched + " of " + near );
			assertTrue( !needed.isEmpty() && prefetched.size() < ( level == 0 ? 18 : 6 ), "level " + level + ": " + prefetched.size() );
		}

		// the ordinary view: the cells of its image, as always
		final List< PrefetchPixel< ? > > ordinary = ViewUtil.findOverlappingBlocks( data, ORDINARY, Intervals.createMinMax( 10, 4, 2, 41, 35, 9 ), new AffineTransform3D(), 3, 0 );

		// x: 7 ... 44 = two blocks, y: 1 ... 38 = two blocks, z: -1 ... 12 = two blocks
		assertEquals( 8, ordinary.size() );
		assertArrayEquals( SIZE, ( ( RandomAccessibleInterval< ? > ) ordinary.get( 0 ).image() ).dimensionsAsLongArray() );
	}

	/** a block around a position in the world */
	static Interval block( final double[] center, final long radius )
	{
		return Intervals.createMinMax(
				Math.round( center[ 0 ] ) - radius, Math.round( center[ 1 ] ) - radius, Math.round( center[ 2 ] ) - radius,
				Math.round( center[ 0 ] ) + radius, Math.round( center[ 1 ] ) + radius, Math.round( center[ 2 ] ) + radius );
	}

	/**
	 * What the driver plans with: the valid region it rebuilds from what a metadata task sends is the one of the
	 * opened image; the threshold of {@code --noiseFactor} is the one of multiview-reconstruction (the noise floor
	 * inside the valid region); {@code --medianFilter} is refused for sheared views.
	 */
	@Test
	public void validRegionOfTheDriverNoiseFloorAndMedianFilter() throws Exception
	{
		// the valid region from the description of the opened image: at a level, halved on the fly, and of the ordinary view
		for ( final long[] downsampling : new long[][] { FULL, { 2, 2, 1 }, { 4, 4, 2 }, { 1, 2, 2 } } )
			for ( final ViewId view : new ViewId[] { TILE0, ORDINARY } )
			{
				final DownsampleTools.Opened opened = SparkInterestPointDetection.openAndDownsample( data.getSequenceDescription().getImgLoader(), view, downsampling, true );
				final ValidRegion expected = ValidRegion.of( vd( data, view ), opened );
				final ValidRegion valid = new SparkInterestPointDetection.OpenedView( opened ).validRegion( data.getSequenceDescription().getViewSetups().get( view.getViewSetupId() ) );
				final Interval image = new FinalInterval( opened.img );

				assertEquals( view.equals( ORDINARY ), valid.isEverything() );
				assertTrue( Intervals.equals( image, valid.interval() ) );
				assertArrayEquals( expected.read( image ), valid.read( image ), Arrays.toString( downsampling ) );
				assertEquals( countValid( expected, image ), SparkInterestPointDetection.regionSize( valid, image ), Arrays.toString( downsampling ) );

				if ( !valid.isEverything() )
					assertTrue( SparkInterestPointDetection.regionSize( valid, image ) < 0.7 * Intervals.numElements( image ) );
			}

		// --noiseFactor: the pooled noise floor of the views, estimated inside their valid regions
		final ExecutorService service = Threads.createFixedExecutorService( 2 );
		final List< ViewDescription > views = Arrays.asList( vd( data, TILE0 ), vd( data, ORDINARY ) );

		final NoiseFloor.Pooled pooled = NoiseFloor.estimate( data.getSequenceDescription().getImgLoader(), views, FULL, SIGMA, LaPlaceFunctions.computeK( 4 ),
				( vd, m ) -> DownsampleTools.anisotropyDoG( vd, m, Double.NaN ), MIN, MAX, NoiseFloor.defaultNumBlocks, NoiseFloor.defaultBlockSize, NoiseFloor.defaultSeed, service );

		service.shutdown();

		StringBuilder output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SparkInterestPointDetection(), output, args( "noise", "-vi", "0,0", "-vi", "0,2", "--noiseFactor", "2" ) ) );

		final SpimData2 result = load();
		final double threshold = Filter_Detections.parseThreshold( result.getViewInterestPoints().getViewInterestPointLists( TILE0 ).getInterestPointList( "noise" ).getParameters() );

		assertTrue( pooled.floor() > 0 );
		assertEquals( pooled.threshold( 2 ), threshold, 0.0 );
		assertTrue( points( result, TILE0, "noise" ).size() > 10 );
		assertInsideFootprint( points( result, TILE0, "noise" ), validRegion( data, TILE0, FULL ), "noise floor" );

		// --medianFilter: refused when a selected view is sheared, nothing is written
		final byte[] before = Files.readAllBytes( xml );

		output = new StringBuilder();
		assertNotEquals( 0, TestShearedViews.run( new SparkInterestPointDetection(), output, args( "median", "--medianFilter", "5" ) ) );
		assertTrue( output.toString().contains( "--medianFilter is not supported for sheared (stage-scanned) views yet: 2 of the 3 selected views are sheared (e.g. tpId=0 setupId=0)." ), output.toString() );
		assertArrayEquals( before, Files.readAllBytes( xml ) );
	}

	/**
	 * The skew limit of the detection is the one of multiview-reconstruction, and a view that is halved on the fly has
	 * its valid region as well. A shear of 6 px per plane with the levels (1,1,1), (2,2,1) and (4,4,1): the level
	 * (4,4,1) rounds its 1.5 px to 2 and is skewed by more than the limit of 20 degrees, so the detection at (4,4,1)
	 * reads the level (2,2,1) and halves it on the fly. The blocks in the padding are dropped, and no point lies next to
	 * the padding.
	 */
	@Test
	public void skewLimitAndViewsHalvedOnTheFly() throws Exception
	{
		final Path dir = tempDir.resolve( "skewed" );
		final long[][] offsets = new long[][] { { 0, 0, 0 } };
		final Map< Integer, double[] > shear = Collections.singletonMap( 0, new double[] { 6, 0 } );

		final SpimData2 skewed = ShearTestData.shearedDataset( dir, new long[][] { { 192, 96, 16 } }, new double[][] { { 0.2, 0.2, 0.5 } }, new int[] { 0 }, shear,
				new int[][] { { 1, 1, 1 }, { 2, 2, 1 }, { 4, 4, 1 } }, ShearTestData.tilesOfBeads( offsets, shear ), ShearTestData.translationsOfTiles( offsets, CAL_Z ) );

		final ShearViewerSetupImgLoader< ?, ? > setupLoader = ( ( ShearViewerImgLoader ) skewed.getSequenceDescription().getImgLoader() ).getSetupImgLoader( 0 );
		final long[] quarter = new long[] { 4, 4, 1 };

		assertEquals( 3, setupLoader.numMipmapLevels() );
		assertEquals( 0.0, setupLoader.getLevelGeometry( 1 ).skew( new double[] { 0.2, 0.2, 0.5 } ), 1e-9 );
		assertTrue( setupLoader.getLevelGeometry( 2 ).skew( new double[] { 0.2, 0.2, 0.5 } ) > DownsampleTools.defaultMaxDetectionSkew );

		// the level (2,2,1), halved in x and y: the canvas of 96 + 3 * 15 = 141 px gives 70
		final DownsampleTools.Opened opened = SparkInterestPointDetection.openAndDownsample( skewed.getSequenceDescription().getImgLoader(), TILE0, quarter, true );

		assertEquals( 1, opened.level );
		assertArrayEquals( new int[] { 1, 1, 0 }, opened.halvings );
		assertArrayEquals( new long[] { 70, 24, 16 }, opened.img.dimensionsAsLongArray() );

		final ValidRegion valid = ValidRegion.of( vd( skewed, TILE0 ), opened );
		final Interval image = new FinalInterval( opened.img );

		// the blocks of 16 x 16 x 8 without a valid pixel
		int padding = 0;

		for ( final FinalInterval block : BinaryMask.tiles( image, new int[] { 16, 16, 8 } ) )
			if ( countValid( valid, block ) == 0 )
				++padding;

		assertTrue( padding > 0 );

		final StringBuilder output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SparkInterestPointDetection(), output,
				"-x", ShearTestData.shearedXml( dir ).toString(), "-l", "quarter", "-s", String.valueOf( SIGMA ), "-t", "0.004", "-i0", String.valueOf( MIN ), "-i1", String.valueOf( MAX ),
				"-dsxy", "4", "--blockSize", "16,16,8", "--localSparkBindAddress" ) );

		assertTrue( output.toString().contains( "more than the limit of the detection (20.0 degrees): reading the level (2.0, 2.0, 1.0)" ), output.toString() );
		assertTrue( output.toString().contains( "tpId=0 setupId=0: " + padding + " of the 20 blocks of" ), output.toString() );

		final List< InterestPoint > points = points( new XmlIoSpimData2().load( ShearTestData.shearedXml( dir ).toUri() ), TILE0, "quarter" );
		final List< InterestPoint > expected = driver( skewed, TILE0, false, quarter, 0.004 );

		// the driver halves the level at once and not block by block: a point may cross the threshold
		System.out.println( "skew limit: " + points.size() + " points at (4,4,1) from the level (2,2,1), the driver has " + expected.size() );

		assertTrue( points.size() > 10, "points: " + points.size() );
		assertTrue( points.size() <= expected.size() && points.size() > 0.6 * expected.size(), points.size() + " points, the driver has " + expected.size() );

		// in the pixels of the opened image no point lies next to the padding
		final double[] l = new double[ 3 ];

		for ( final InterestPoint p : points )
		{
			opened.mipmapTransform.applyInverse( l, p.getL() );

			assertTrue( valid.isValidAround( new long[] { Math.round( l[ 0 ] ), Math.round( l[ 1 ] ), Math.round( l[ 2 ] ) }, 1 ), "a point next to the padding: " + Arrays.toString( l ) );
		}
	}

	/** the points that lie at least {@code margin} pixels inside one of the regions */
	static List< InterestPoint > inside( final List< InterestPoint > points, final List< Interval > regions, final double margin )
	{
		final List< InterestPoint > inside = new ArrayList<>();

		for ( final InterestPoint p : points )
			if ( regions.stream().anyMatch( region -> depth( p.getL(), region ) >= margin ) )
				inside.add( p );

		return inside;
	}

	/** the number in the output that a pattern captures as its first group */
	static long number( final String output, final String regex )
	{
		final Matcher m = Pattern.compile( regex ).matcher( output );
		assertTrue( m.find(), "'" + regex + "' not found in the output" );

		return Long.parseLong( m.group( 1 ) );
	}
}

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
import java.util.List;
import java.util.concurrent.ExecutorService;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import mpicbg.spim.data.sequence.ViewDescription;
import mpicbg.spim.data.sequence.ViewId;
import net.imglib2.FinalInterval;
import net.imglib2.Interval;
import net.imglib2.util.Intervals;
import net.preibisch.legacy.registration.bead.laplace.LaPlaceFunctions;
import net.preibisch.mvrecon.Threads;
import net.preibisch.mvrecon.fiji.plugin.Filter_Detections;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.fiji.spimdata.XmlIoSpimData2;
import net.preibisch.mvrecon.fiji.spimdata.interestpoints.InterestPoint;
import net.preibisch.mvrecon.fiji.spimdata.masks.MaskBox;
import net.preibisch.mvrecon.fiji.spimdata.masks.MaskTools;
import net.preibisch.mvrecon.fiji.spimdata.masks.ViewMasks;
import net.preibisch.mvrecon.process.downsampling.DownsampleTools;
import net.preibisch.mvrecon.process.interestpointdetection.NoiseFloor;
import net.preibisch.mvrecon.process.interestpointdetection.methods.dog.DoG;
import net.preibisch.mvrecon.process.interestpointdetection.methods.dog.DoGParameters;
import net.preibisch.mvrecon.process.interestpointdetection.methods.scalespace.ScaleSpace;
import net.preibisch.mvrecon.process.interestpointdetection.methods.scalespace.ScaleSpaceDetectionParameters;
import net.preibisch.mvrecon.process.validregion.ValidRegion;

/**
 * {@code detect-interestpoints} on views with masks: two tiles of beads ({@link MaskTestData}, the ground truth of
 * {@link ShearTestData#beads}), whose masks are boxes, or stored masks in {@code masks.zarr} next to the XML; the
 * second tile has a subtractive box on top that takes away whole blocks. The points of the Difference-of-Gaussian and
 * of the scale space are those of multiview-reconstruction's drivers with the masks of the dataset, no point lies on
 * or next to a pixel that a mask excludes (the same detection without masks finds points there), blocks without a
 * valid pixel get no task, the driver plans with the valid region the tasks detect in, the quota of a region and the
 * noise floor count valid pixels only, and a view without a mask is detected as before, bit for bit.
 */
public class TestSparkMaskedDetection
{
	static final double SIGMA = 1.8;
	static final double THRESHOLD = 0.02;
	static final double MIN = 0;
	static final double MAX = 1200;

	static final long[] FULL = new long[] { 1, 1, 1 };

	/** on top of the masks of the second tile: nothing is valid from x = 32 and y = 32 on, which are two blocks of 32 x 32 x 8 */
	static final MaskBox CORNER = new MaskBox( new double[] { 32, 32, Double.NEGATIVE_INFINITY }, new double[] { Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY }, false, null );

	@TempDir
	Path tempDir;

	/** the dataset of the two tiles of beads in {@code dir} with its masks: boxes or stored masks, and the corner box of the second tile */
	static SpimData2 maskedDataset( final Path dir, final boolean stored ) throws Exception
	{
		final SpimData2 data = MaskTestData.dataset( dir, 1, MaskTestData.beads() );

		MaskTools.addBox( data, Arrays.asList( MaskTestData.TILE1 ), CORNER );
		MaskTestData.addMasks( data, dir, stored );

		return new XmlIoSpimData2().load( MaskTestData.xml( dir ).toUri() );
	}

	/** the arguments of a detection at full resolution */
	static String[] args( final Path dir, final String label, final String... more )
	{
		final List< String > args = new ArrayList<>( Arrays.asList(
				"-x", MaskTestData.xml( dir ).toString(), "-l", label, "-s", String.valueOf( SIGMA ), "-i0", String.valueOf( MIN ), "-i1", String.valueOf( MAX ), "-dsxy", "1", "--localSparkBindAddress" ) );
		args.addAll( Arrays.asList( more ) );

		if ( !args.contains( "--noiseFactor" ) )
			args.addAll( Arrays.asList( "-t", String.valueOf( THRESHOLD ) ) );

		return args.toArray( new String[ 0 ] );
	}

	static ViewDescription vd( final SpimData2 data, final ViewId view )
	{
		return data.getSequenceDescription().getViewDescription( view );
	}

	/**
	 * The detection of multiview-reconstruction's driver in one view.
	 *
	 * @param masks the masks of the dataset, {@code null} to detect without them
	 */
	static List< InterestPoint > driver( final SpimData2 data, final ViewId view, final boolean scaleSpace, final ViewMasks masks )
	{
		if ( scaleSpace )
		{
			final ScaleSpaceDetectionParameters p = new ScaleSpaceDetectionParameters( Collections.singletonList( vd( data, view ) ), data.getSequenceDescription().getImgLoader() );

			p.downsampling = FULL;
			p.minIntensity = MIN;
			p.maxIntensity = MAX;
			p.scaleSpace.sigmaMin = SIGMA;
			p.scaleSpace.threshold = THRESHOLD;
			p.scaleSpace.octaves = 2;
			p.masks = masks;

			return ScaleSpace.findInterestPoints( p ).get( view );
		}
		else
		{
			final DoGParameters p = new DoGParameters( Collections.singletonList( vd( data, view ) ), data.getSequenceDescription().getImgLoader(), SIGMA, THRESHOLD );

			p.downsampling = FULL;
			p.localization = 1;
			p.minIntensity = MIN;
			p.maxIntensity = MAX;
			p.masks = masks;

			return DoG.findInterestPoints( p ).get( view );
		}
	}

	/** the valid region of a view as the detection opens it at full resolution, with the masks of the dataset */
	static ValidRegion validRegion( final SpimData2 data, final ViewId view )
	{
		return ValidRegion.of( vd( data, view ), DownsampleTools.openAndDownsampleDetailed( data.getSequenceDescription().getImgLoader(), view, FULL, true ), data.getViewMasks() );
	}

	/** no point lies on a pixel that the mask excludes, or next to one */
	static void assertInsideMask( final List< InterestPoint > points, final ValidRegion valid, final String name )
	{
		for ( final InterestPoint p : points )
			assertTrue( valid.isValidAround( TestSparkShearDetection.pixel( p ), 1 ), name + ": a point on or next to a masked pixel " + Arrays.toString( p.getL() ) );
	}

	/** the points that lie on a pixel that is not valid */
	static int onInvalidPixels( final List< InterestPoint > points, final ValidRegion valid )
	{
		int n = 0;

		for ( final InterestPoint p : points )
			if ( !valid.isValid( TestSparkShearDetection.pixel( p ) ) )
				++n;

		return n;
	}

	static void assertSamePoints( final List< InterestPoint > expected, final List< InterestPoint > points, final String name )
	{
		double maxDistance = 0;

		assertEquals( expected.size(), points.size(), name );

		for ( final InterestPoint p : points )
		{
			final InterestPoint q = TestSparkShearDetection.nearest( expected, p );

			maxDistance = Math.max( maxDistance, TestSparkShearDetection.distance( p, q ) );

			assertEquals( q.getResponse(), p.getResponse(), 0.0, name + ": response" );
			assertEquals( q.getSigma(), p.getSigma(), 0.0, name + ": sigma" );
			assertEquals( q.getIntensity(), p.getIntensity(), 0.0, name + ": intensity" );
		}

		// the store keeps positions as float
		assertTrue( maxDistance < 1e-4, name + ": positions differ by " + maxDistance );
	}

	/**
	 * The Difference-of-Gaussian in one block per view and in blocks, for boxes and for stored masks, and the scale
	 * space in blocks: the points are those of multiview-reconstruction's drivers with the masks of the dataset (with
	 * blocks every point is a point of the driver, and the driver has no other points than those along the faces
	 * between two blocks, as without masks). No point lies on or next to a masked pixel, while the driver without
	 * masks finds points there; the two blocks of the second tile that its mask excludes get no task.
	 */
	@Test
	public void pointsOfTheDrivers() throws Exception
	{
		final Interval image = new FinalInterval( MaskTestData.SIZE );
		final int[] blockSize = new int[] { 32, 32, 8 };
		final ViewId[] views = new ViewId[] { MaskTestData.TILE0, MaskTestData.TILE1 };

		for ( final boolean stored : new boolean[] { false, true } )
		{
			final Path dir = tempDir.resolve( stored ? "stored" : "boxes" );
			final SpimData2 data = maskedDataset( dir, stored );
			final String kind = stored ? "stored masks" : "boxes";

			// in blocks: of the 16 blocks the two in the corner of the second tile hold no valid pixel
			StringBuilder output = new StringBuilder();
			assertEquals( 0, TestShearedViews.run( new SparkInterestPointDetection(), output, args( dir, "blocks", "--blockSize", "32,32,8" ) ), kind );

			assertTrue( output.toString().contains( "tpId=0 setupId=0 is detected inside its valid region only (its mask: " ), output.toString() );
			assertTrue( output.toString().contains( "tpId=0 setupId=1 is detected inside its valid region only (its mask: " ), output.toString() );
			assertTrue( output.toString().contains( "tpId=0 setupId=0: 0 of the 8 blocks of" ), output.toString() );
			assertTrue( output.toString().contains( "tpId=0 setupId=1: 2 of the 8 blocks of" ), output.toString() );
			assertTrue( output.toString().contains( "hold no valid pixel (they lie outside the mask of the view) and are not processed." ), output.toString() );
			assertTrue( output.toString().contains( "Total number of jobs for interest point detection: 14 (2 blocks without a valid pixel dropped, outside the valid regions of 2 view(s), 2 of them with a mask)" ), output.toString() );

			// one block per view
			output = new StringBuilder();
			assertEquals( 0, TestShearedViews.run( new SparkInterestPointDetection(), output, args( dir, "whole" ) ), kind );
			assertTrue( output.toString().contains( "Total number of jobs for interest point detection: 2 (0 blocks without a valid pixel dropped" ), output.toString() );

			// the scale space (which takes longer) for the stored masks, in blocks
			if ( stored )
			{
				output = new StringBuilder();
				assertEquals( 0, TestShearedViews.run( new SparkInterestPointDetection(), output, args( dir, "scalespace", "--method", "SCALE_SPACE", "--octaves", "2", "--blockSize", "64,64,8" ) ), kind );
			}

			final SpimData2 result = new XmlIoSpimData2().load( MaskTestData.xml( dir ).toUri() );

			// the XML the detections saved still has the masks
			assertEquals( data.getViewMasks().getDefinitions(), result.getViewMasks().getDefinitions(), kind );
			assertEquals( data.getViewMasks().getAssignments(), result.getViewMasks().getAssignments(), kind );

			for ( final ViewId view : views )
			{
				final String name = "DoG, " + kind + ", view setup " + view.getViewSetupId();
				final ValidRegion valid = validRegion( data, view );
				final List< InterestPoint > expected = driver( data, view, false, data.getViewMasks() );
				final List< InterestPoint > unmasked = driver( data, view, false, null );

				assertFalse( valid.isEverything() );
				assertTrue( expected.size() > 10, name + ": points of the driver " + expected.size() );

				// the mask matters: without it there are points where it excludes pixels
				assertTrue( onInvalidPixels( unmasked, valid ) > 0, name + ": the driver without masks has no point on a masked pixel" );
				assertEquals( 0, onInvalidPixels( expected, valid ), name );

				// one block: the points of the driver
				final List< InterestPoint > whole = TestSparkShearDetection.points( result, view, "whole" );

				assertSamePoints( expected, whole, name + ", one block" );
				assertInsideMask( whole, valid, name );

				// blocks: points of the driver, and all of them but those at the faces between blocks
				final List< InterestPoint > inBlocks = TestSparkShearDetection.points( result, view, "blocks" );
				final int lost = TestSparkShearDetection.assertPointsOfDriver( inBlocks, expected, Collections.singletonList( image ), blockSize, name + ", blocks" );

				assertInsideMask( inBlocks, valid, name );
				assertTrue( inBlocks.size() > 0.6 * expected.size(), name + ", blocks: " + inBlocks.size() + " of " + expected.size() );

				System.out.println( name + ": the driver has " + expected.size() + " points with the masks (" + unmasked.size() + " without, " + onInvalidPixels( unmasked, valid ) + " of them on masked pixels); one block: " +
						whole.size() + " points, those of the driver; blocks of 32x32x8: " + inBlocks.size() + ", all of them points of the driver, " + lost + " lost at the faces between blocks" );

				if ( stored )
				{
					final List< InterestPoint > expectedScaleSpace = driver( data, view, true, data.getViewMasks() );
					final List< InterestPoint > scaleSpace = TestSparkShearDetection.points( result, view, "scalespace" );

					assertTrue( expectedScaleSpace.size() > 10, name + ": points of the scale space driver " + expectedScaleSpace.size() );
					assertSamePoints( expectedScaleSpace, scaleSpace, "scale space, " + kind + ", view setup " + view.getViewSetupId() );
					assertInsideMask( scaleSpace, valid, "scale space" );

					System.out.println( "scale space, " + kind + ", view setup " + view.getViewSetupId() + ", blocks of 64x64x8: " + scaleSpace.size() + " points, those of the driver" );
				}
			}
		}
	}

	/**
	 * What the driver plans with: the valid region it rebuilds from what a metadata task sends and the masks of the
	 * dataset is the one the tasks detect in (at a level, and halved on the fly), and the size of a region is the
	 * number of its valid pixels. The threshold of {@code --noiseFactor} is the one of multiview-reconstruction with
	 * masks. {@code --medianFilter} is refused for views with masks.
	 */
	@Test
	public void validRegionOfTheDriverNoiseFloorAndMedianFilter() throws Exception
	{
		final Path dir = tempDir.resolve( "planning" );
		final SpimData2 data = maskedDataset( dir, true );

		for ( final long[] downsampling : new long[][] { FULL, { 2, 2, 1 }, { 4, 4, 2 } } )
			for ( final ViewId view : new ViewId[] { MaskTestData.TILE0, MaskTestData.TILE1 } )
			{
				final DownsampleTools.Opened opened = SparkInterestPointDetection.openAndDownsample( data.getSequenceDescription().getImgLoader(), view, downsampling, true );
				final ValidRegion expected = ValidRegion.of( vd( data, view ), opened, data.getViewMasks() );
				final ValidRegion valid = new SparkInterestPointDetection.OpenedView( opened ).validRegion( data.getSequenceDescription().getViewSetups().get( view.getViewSetupId() ), data.getViewMasks(), view );
				final Interval image = new FinalInterval( opened.img );
				final String name = Arrays.toString( downsampling ) + ", view setup " + view.getViewSetupId();

				assertFalse( valid.isEverything(), name );
				assertTrue( Intervals.equals( image, valid.interval() ), name );
				assertArrayEquals( expected.read( image ), valid.read( image ), name );

				final long numValid = TestSparkShearDetection.countValid( expected, image );

				assertEquals( numValid, SparkInterestPointDetection.regionSize( valid, image ), name );
				assertTrue( numValid > 0 && numValid < 0.95 * Intervals.numElements( image ), name + ": " + numValid + " of " + Intervals.numElements( image ) );

				// without the masks the view is valid everywhere, as before
				assertTrue( new SparkInterestPointDetection.OpenedView( opened ).validRegion( data.getSequenceDescription().getViewSetups().get( view.getViewSetupId() ) ).isEverything(), name );
			}

		// --noiseFactor: the pooled noise floor of the views, estimated inside their masks
		final ExecutorService service = Threads.createFixedExecutorService( 2 );
		final List< ViewDescription > views = Arrays.asList( vd( data, MaskTestData.TILE0 ), vd( data, MaskTestData.TILE1 ) );

		final NoiseFloor.Pooled pooled = NoiseFloor.estimate( data.getSequenceDescription().getImgLoader(), views, data.getViewMasks(), FULL, SIGMA, LaPlaceFunctions.computeK( 4 ),
				( vd, m ) -> DownsampleTools.anisotropyDoG( vd, m, Double.NaN ), MIN, MAX, null, NoiseFloor.defaultNumBlocks, NoiseFloor.defaultBlockSize, NoiseFloor.defaultSeed, service );

		final NoiseFloor.Pooled pooledWithoutMasks = NoiseFloor.estimate( data.getSequenceDescription().getImgLoader(), views, null, FULL, SIGMA, LaPlaceFunctions.computeK( 4 ),
				( vd, m ) -> DownsampleTools.anisotropyDoG( vd, m, Double.NaN ), MIN, MAX, null, NoiseFloor.defaultNumBlocks, NoiseFloor.defaultBlockSize, NoiseFloor.defaultSeed, service );

		service.shutdown();

		StringBuilder output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SparkInterestPointDetection(), output, args( dir, "noise", "--noiseFactor", "2" ) ) );

		final SpimData2 result = new XmlIoSpimData2().load( MaskTestData.xml( dir ).toUri() );
		final double threshold = Filter_Detections.parseThreshold( result.getViewInterestPoints().getViewInterestPointLists( MaskTestData.TILE0 ).getInterestPointList( "noise" ).getParameters() );

		assertTrue( pooled.floor() > 0 );
		assertEquals( pooled.threshold( 2 ), threshold, 0.0 );
		assertInsideMask( TestSparkShearDetection.points( result, MaskTestData.TILE0, "noise" ), validRegion( data, MaskTestData.TILE0 ), "noise floor" );

		System.out.println( "noise floor inside the masks " + pooled.floor() + " (without masks " + pooledWithoutMasks.floor() + "), threshold of the command " + threshold );

		// --medianFilter: refused when a selected view has a mask, nothing is written
		final byte[] before = Files.readAllBytes( MaskTestData.xml( dir ) );

		output = new StringBuilder();
		assertNotEquals( 0, TestShearedViews.run( new SparkInterestPointDetection(), output, args( dir, "median", "--medianFilter", "5" ) ) );
		assertTrue( output.toString().contains( "--medianFilter is not supported for views with masks yet: 2 of the 2 selected views have a mask (e.g. tpId=0 setupId=0)." ), output.toString() );
		assertArrayEquals( before, Files.readAllBytes( MaskTestData.xml( dir ) ) );
	}

	/**
	 * A view without a mask in a dataset with masks is detected as before the dataset had masks: the same points, bit
	 * for bit (ids, positions, response, sigma, intensity), in blocks.
	 */
	@Test
	public void viewsWithoutMaskAreDetectedAsBefore() throws Exception
	{
		final Path dir = tempDir.resolve( "unmasked" );
		final SpimData2 data = MaskTestData.dataset( dir, 1, MaskTestData.beads() );

		StringBuilder output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SparkInterestPointDetection(), output, args( dir, "before", "--blockSize", "32,32,8" ) ) );
		assertFalse( output.toString().contains( "valid region" ), output.toString() );
		assertTrue( output.toString().contains( "Total number of jobs for interest point detection: 16\n" ), output.toString() );

		// the first tile gets a mask
		final SpimData2 withPoints = new XmlIoSpimData2().load( MaskTestData.xml( dir ).toUri() );

		MaskTools.addBox( withPoints, Arrays.asList( MaskTestData.TILE0 ), MaskBox.range( 2, 2, 13, true ) );
		assertTrue( new XmlIoSpimData2().save( withPoints, MaskTestData.xml( dir ).toUri() ) );

		output = new StringBuilder();
		assertEquals( 0, TestShearedViews.run( new SparkInterestPointDetection(), output, args( dir, "after", "--blockSize", "32,32,8" ) ) );
		assertTrue( output.toString().contains( "tpId=0 setupId=0 is detected inside its valid region only" ), output.toString() );
		assertFalse( output.toString().contains( "tpId=0 setupId=1 is detected inside its valid region only" ), output.toString() );

		final SpimData2 result = new XmlIoSpimData2().load( MaskTestData.xml( dir ).toUri() );

		// the view without a mask: identical
		final List< InterestPoint > before = TestSparkShearDetection.points( result, MaskTestData.TILE1, "before" );
		final List< InterestPoint > after = TestSparkShearDetection.points( result, MaskTestData.TILE1, "after" );

		assertTrue( before.size() > 10 );
		assertEquals( before.size(), after.size() );

		for ( int i = 0; i < before.size(); ++i )
		{
			assertEquals( before.get( i ).getId(), after.get( i ).getId() );
			assertArrayEquals( before.get( i ).getL(), after.get( i ).getL(), 0.0 );
			assertEquals( before.get( i ).getResponse(), after.get( i ).getResponse(), 0.0 );
			assertEquals( before.get( i ).getSigma(), after.get( i ).getSigma(), 0.0 );
			assertEquals( before.get( i ).getIntensity(), after.get( i ).getIntensity(), 0.0 );
		}

		// the view with the mask: fewer points, none in the planes the mask excludes
		final List< InterestPoint > masked = TestSparkShearDetection.points( result, MaskTestData.TILE0, "after" );

		assertTrue( masked.size() < TestSparkShearDetection.points( result, MaskTestData.TILE0, "before" ).size() );
		assertInsideMask( masked, validRegion( result, MaskTestData.TILE0 ), "after" );

		System.out.println( "view without a mask: " + after.size() + " points before and after the dataset got masks, identical; the view with a mask: " +
				TestSparkShearDetection.points( result, MaskTestData.TILE0, "before" ).size() + " before, " + masked.size() + " with its mask" );
	}
}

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
package net.preibisch.bigstitcher.spark.util;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.Callable;

import mpicbg.spim.data.SpimData;
import mpicbg.spim.data.generic.sequence.BasicMultiResolutionSetupImgLoader;
import mpicbg.spim.data.generic.sequence.BasicSetupImgLoader;
import mpicbg.spim.data.registration.ViewRegistration;
import mpicbg.spim.data.sequence.ImgLoader;
import mpicbg.spim.data.sequence.SetupImgLoader;
import mpicbg.spim.data.sequence.ViewId;
import net.imglib2.Dimensions;
import net.imglib2.FinalInterval;
import net.imglib2.Interval;
import net.imglib2.RandomAccessible;
import net.imglib2.RandomAccessibleInterval;
import net.imglib2.img.cell.AbstractCellImg;
import net.imglib2.img.cell.CellGrid;
import net.imglib2.iterator.IntervalIterator;
import net.imglib2.iterator.LocalizingIntervalIterator;
import net.imglib2.realtransform.AffineTransform3D;
import net.imglib2.transform.integer.BoundingBox;
import net.imglib2.transform.integer.MixedTransform;
import net.imglib2.util.Intervals;
import net.imglib2.util.Pair;
import net.imglib2.view.IntervalView;
import net.imglib2.view.MixedTransformView;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.fiji.spimdata.ViewExtent;
import net.preibisch.mvrecon.fiji.spimdata.imgloaders.shear.ShearViewerImgLoader;
import net.preibisch.mvrecon.fiji.spimdata.imgloaders.shear.ShearViewerSetupImgLoader;
import net.preibisch.mvrecon.fiji.spimdata.masks.MaskDefinition;
import net.preibisch.mvrecon.fiji.spimdata.masks.MaskTools;
import net.preibisch.mvrecon.fiji.spimdata.masks.StoredMask;
import net.preibisch.mvrecon.fiji.spimdata.masks.ViewMasks;
import net.preibisch.mvrecon.fiji.spimdata.shear.Shear;
import net.preibisch.mvrecon.fiji.spimdata.shear.ShearGeometry;
import net.preibisch.mvrecon.process.downsampling.DownsampleTools;
import net.preibisch.mvrecon.process.interestpointregistration.pairwise.constellation.grouping.Group;
import net.preibisch.mvrecon.process.interestpointregistration.pairwise.constellation.overlap.ParallelepipedOverlap;
import util.Grid;

/**
 * Static helpers around the views of a {@link SpimData} dataset: looking up dimensions and
 * registrations, estimating transformed bounding boxes, interval arithmetic and
 * {@link #findOverlappingBlocks(SpimData, ViewId, Interval, AffineTransform3D, int)}, which determines
 * the cells of a (multi-resolution) image that have to be prefetched to render a given block in
 * world coordinates.
 */
public class ViewUtil
{
	/**
	 * Prints a simple ten-segment text progress bar to {@code System.out}, overwriting the current line
	 * (carriage return); a newline is appended once {@code remain == total}.
	 * Code from: https://stackoverflow.com/questions/852665/command-line-progress-bar-in-java
	 *
	 * @param remain number of items processed so far
	 * @param total total number of items
	 * @throws IllegalArgumentException if {@code remain > total}
	 */
	public static void progressPercentage(int remain, int total) {
		if (remain > total) {
			throw new IllegalArgumentException();
		}
		int maxBareSize = 10; // 10unit for 100%
		int remainProcent = ((100 * remain) / total) / maxBareSize;
		char defaultChar = '-';
		String icon = "*";
		String bare = new String(new char[maxBareSize]).replace('\0', defaultChar) + "]";
		StringBuilder bareDone = new StringBuilder();
		bareDone.append("[");
		for (int i = 0; i < remainProcent; i++) {
			bareDone.append(icon);
		}
		String bareRemain = bare.substring(remainProcent, bare.length());
		System.out.print("\r" + bareDone + bareRemain + " " + remainProcent * 10 + "%");
		if (remain == total) {
			System.out.print("\n");
		}
	}

	public static void main(String[] args) {
		for (int i = 0; i <= 200; i = i + 20) {
			progressPercentage(i, 200);
			try {
				Thread.sleep(500);
			} catch (Exception e) {
			}
		}
	}

	/**
	 * Number of pixels in an interval, i.e. the product of its dimensions.
	 *
	 * @param interval the interval, may be {@code null}
	 * @return the product of all dimensions, or {@code 0} if {@code interval} is {@code null} or has no
	 *         dimensions
	 */
	public static long size( final Interval interval )
	{
		if ( interval == null || interval.numDimensions() == 0 )
			return 0;

		long size = interval.dimension( 0 );

		for ( int d = 1; d < interval.numDimensions(); ++d )
			size *= interval.dimension( d );

		return size;
	}

	/**
	 * Tests whether two intervals share at least one pixel.
	 *
	 * @param interval1 first interval
	 * @param interval2 second interval
	 * @return {@code true} if the intersection of both intervals is non-empty
	 */
	public static boolean overlaps( final Interval interval1, final Interval interval2 )
	{
		return !Intervals.isEmpty( Intervals.intersect( interval1, interval2 ) );
	}

	/**
	 * Returns the image size of a view as recorded in its {@code ViewSetup} (no image data is loaded). For a
	 * sheared (stage-scanned) view this is the canvas, the raw stack with every plane shifted by whole pixels and
	 * padded with zeros to a box; where the view has data is its extent, {@link #getExtent(SpimData, ViewId)}, which
	 * is what planning code has to ask for.
	 *
	 * @param data the dataset
	 * @param viewId the view whose dimensions to look up
	 * @return the dimensions stored in the view's {@code ViewSetup}
	 */
	public static Dimensions getDimensions(final SpimData data, final ViewId viewId ) throws IllegalArgumentException
	{
		return data.getSequenceDescription().getViewDescription( viewId ).getViewSetup().getSize();
		/*
		final ImgLoader imgLoader = data.getSequenceDescription().getImgLoader();
		final SetupImgLoader<?> setupImgLoader = imgLoader.getSetupImgLoader(viewId.getViewSetupId());
		if (setupImgLoader == null) {
			throw new IllegalArgumentException(
					"failed to find setupImgLoader for " + viewIdToString(viewId) + " in " + data);
		}
		return setupImgLoader.getImageSize(viewId.getTimePointId() );
		*/
	}

	/**
	 * Returns the extent of a view, i.e. where it has data ({@link ViewExtent}): the image box of an ordinary view,
	 * the footprint of a sheared (stage-scanned) one (its raw stack, placed in the canvas by the whole pixels each
	 * plane is shifted by), never the canvas box. Read from the view's {@code ViewSetup}, no image data is loaded.
	 *
	 * @param data the dataset
	 * @param viewId the view whose extent to look up
	 * @return the extent of the view
	 * @throws IllegalArgumentException if the view setup has neither a size nor a shear
	 */
	public static ViewExtent getExtent( final SpimData data, final ViewId viewId ) throws IllegalArgumentException
	{
		final ViewExtent extent = ViewExtent.of( data.getSequenceDescription().getViewDescription( viewId ).getViewSetup() );

		if ( extent == null )
			throw new IllegalArgumentException( "the view setup of " + viewIdToString( viewId ) + " has no image size in " + data );

		return extent;
	}

	/**
	 * The sheared (stage-scanned) views among the given ones: those whose view setup has a {@link Shear}. The image
	 * of such a view is its canvas, only the footprint of its raw stack in it is data.
	 *
	 * @param data the dataset
	 * @param viewIds the views to look at
	 * @return the sheared views, in the order given
	 */
	public static List< ViewId > shearedViews( final SpimData data, final Collection< ? extends ViewId > viewIds )
	{
		final List< ViewId > sheared = new ArrayList<>();

		for ( final ViewId viewId : viewIds )
			if ( Shear.isSheared( data.getSequenceDescription().getViewSetups().get( viewId.getViewSetupId() ) ) )
				sheared.add( viewId );

		return sheared;
	}

	/**
	 * The one place where commands that cannot process sheared (stage-scanned) views say so: such a command calls this
	 * with the views it would process before it computes anything and stops with the message if there is one. To let
	 * a command process sheared views, remove its call.
	 *
	 * @param data the dataset
	 * @param viewIds the views the command would process
	 * @param what what is not supported, as the beginning of a sentence, e.g. {@code "Pairwise stitching (stitching)"}
	 * @param why why not, or what to do instead, as one or more sentences (may be {@code null})
	 * @return {@code null} if none of the views is sheared, otherwise the message
	 */
	public static String shearedViewsNotSupported( final SpimData data, final Collection< ? extends ViewId > viewIds, final String what, final String why )
	{
		final List< ViewId > sheared = shearedViews( data, viewIds );

		if ( sheared.isEmpty() )
			return null;

		return what + " is not supported for sheared (stage-scanned) views yet: " + sheared.size() + " of the " + viewIds.size() + " selected views are sheared (e.g. " +
				Group.pvid( sheared.get( 0 ) ) + ")." + ( why == null ? "" : " " + why ) + " Nothing was computed or written.";
	}

	/**
	 * The views among the given ones that have a mask ({@code SpimData2.getViewMasks()}: a stored mask, a box set, or
	 * both). A pixel of such a view is used only where its mask is valid, wherever masks are supported.
	 *
	 * @param data the dataset
	 * @param viewIds the views to look at
	 * @return the views with a mask, in the order given
	 */
	public static List< ViewId > maskedViews( final SpimData2 data, final Collection< ? extends ViewId > viewIds )
	{
		return MaskTools.viewsWithMasks( data, viewIds );
	}

	/**
	 * Whether the data of the stored masks of views can be opened ({@code masks.zarr} next to the XML), looked at once
	 * on the driver before anything is computed: a mask whose data is gone is otherwise noticed by the first task
	 * that uses it. Only the metadata of the masks is read.
	 *
	 * @param data the dataset
	 * @param viewIds the views a command would process
	 * @return {@code null} if the stored mask of every view that has one can be opened (or no view has one),
	 *         otherwise the message
	 */
	public static String missingMaskData( final SpimData2 data, final Collection< ? extends ViewId > viewIds )
	{
		final ViewMasks masks = data.getViewMasks();
		final List< StoredMask > checked = new ArrayList<>();

		for ( final ViewId viewId : maskedViews( data, viewIds ) )
		{
			final MaskDefinition definition = masks.get( viewId );

			if ( definition == null || !definition.hasStored() || checked.contains( definition.stored() ) )
				continue;

			checked.add( definition.stored() );

			try
			{
				masks.levels( definition.stored() );
			}
			catch ( final RuntimeException e )
			{
				return "The mask of " + Group.pvid( viewId ) + " cannot be used: " + e.getMessage() + " Nothing was computed or written.";
			}
		}

		return null;
	}

	/**
	 * For commands that do not use the masks of views yet (they compute on all pixels of a view): what to say about
	 * it, so that masks are never ignored silently.
	 *
	 * @param data the dataset
	 * @param viewIds the views the command processes
	 * @param what what ignores the masks, as the beginning of a sentence, e.g. {@code "Pairwise stitching (stitching)"}
	 * @return {@code null} if none of the views has a mask, otherwise the message
	 */
	public static String masksNotUsed( final SpimData2 data, final Collection< ? extends ViewId > viewIds, final String what )
	{
		final List< ViewId > masked = maskedViews( data, viewIds );

		if ( masked.isEmpty() )
			return null;

		return "WARNING: " + what + " does not use the masks of views yet: " + masked.size() + " of the " + viewIds.size() + " selected views have a mask (e.g. " +
				Group.pvid( masked.get( 0 ) ) + "), all of their pixels are used.";
	}

	/**
	 * Looks up the {@link ViewRegistration} of a view and calls {@code updateModel()} on it so that its
	 * concatenated model reflects the current list of transformations.
	 *
	 * @param data the dataset
	 * @param viewId the view whose registration to look up
	 * @return the (updated) registration
	 * @throws IllegalArgumentException if the dataset has no registration for {@code viewId}
	 */
	public static ViewRegistration getViewRegistration(final SpimData data, final ViewId viewId ) throws IllegalArgumentException
	{
		final ViewRegistration reg = data.getViewRegistrations().getViewRegistration( viewId );
		if (reg == null) {
			throw new IllegalArgumentException(
					"failed to find viewRegistration for " + viewIdToString(viewId) + " in " + data);
		}

		reg.updateModel(); // TODO: This shouldn't be necessary, right?

		return reg;
	}

	/**
	 * Get the estimated bounding box of the specified view in world coordinates.
	 * This transforms the image dimension for {@code viewId} with the {@code
	 * ViewRegistration} for {@code viewId}, and takes the bounding box.
	 */
	/*
	public static Interval getTransformedBoundingBox( final SpimData data, final ViewId viewId ) throws IllegalArgumentException
	{
		final Dimensions dim = getDimensions( data, viewId );
		final ViewRegistration reg = getViewRegistration( data, viewId );

		return Intervals.smallestContainingInterval( reg.getModel().estimateBounds( new FinalInterval( dim ) ) );
	}
	*/

	/**
	 * Get the estimated bounding box of the specified view in world coordinates.
	 * This transforms the extent of {@code viewId} ({@link #getExtent(SpimData, ViewId)}: the image box,
	 * for a sheared view its footprint and not the canvas box) with the given
	 * transformation {@code t} and takes the smallest containing integer interval.
	 *
	 * @param data the dataset (used to look up the extent of {@code viewId})
	 * @param viewId the view whose bounding box to estimate
	 * @param t the transformation from image to world coordinates applied to the view
	 * @return the smallest integer interval containing the transformed bounds of the view's extent
	 */
	public static Interval getTransformedBoundingBox( final SpimData data, final ViewId viewId, final AffineTransform3D t ) throws IllegalArgumentException
	{
		return Intervals.smallestContainingInterval( getExtent( data, viewId ).boundingBox( t ) );
	}

	/**
	 * Whether the extent of a view reaches an interval in world coordinates, for a view whose bounding box
	 * ({@link #getTransformedBoundingBox(SpimData, ViewId, AffineTransform3D)}) does. The extent of a sheared
	 * (stage-scanned) view is a slanted part of its image (the footprint of its raw stack in the zero-padded
	 * canvas), so its bounding box can reach an interval that only the padding reaches: for such a view the
	 * footprint and the interval are tested exactly ({@link ParallelepipedOverlap#intersects(double[][], double[][])}).
	 * The extent of every other view fills its image box, for which the bounding box decides (as always).
	 *
	 * @param data the dataset (used to look up the extent of {@code viewId})
	 * @param viewId the view
	 * @param t the transformation from image to world coordinates applied to the view
	 * @param interval the interval in world coordinates
	 * @return {@code false} if the view is sheared and its footprint does not reach {@code interval}, otherwise {@code true}
	 */
	public static boolean extentOverlaps( final SpimData data, final ViewId viewId, final AffineTransform3D t, final Interval interval ) throws IllegalArgumentException
	{
		final ViewExtent extent = getExtent( data, viewId );

		if ( extent.isImageBox() || interval.numDimensions() < 3 )
			return true;

		// the 8 corners of the interval in the order of ParallelepipedOverlap (bit 0 of the index = x, bit 1 = y, bit 2 = z)
		final double[][] corners = new double[ 8 ][ 3 ];

		for ( int i = 0; i < 8; ++i )
			for ( int d = 0; d < 3; ++d )
				corners[ i ][ d ] = ( ( i >> d ) & 1 ) == 0 ? interval.min( d ) : interval.max( d );

		return ParallelepipedOverlap.intersects( extent.corners( t ), corners );
	}

	/**
	 * Formats a {@link ViewId} as a small JSON-like string, e.g. {@code {"setupId": 3, "timePointId": 0}}.
	 *
	 * @param viewId the view id, may be {@code null}
	 * @return the formatted string, or {@code null} if {@code viewId} is {@code null}
	 */
	public static String viewIdToString(final ViewId viewId) {
		return viewId == null ?
			   null : "{\"setupId\": " + viewId.getViewSetupId() + ", \"timePointId\": " + viewId.getTimePointId() + "}";
	}

	/**
	 * Find cells of the given {@code ViewId} required to produce the given
	 * {@code fusedBlock} interval in world coordinates. If {@code data} is
	 * multi-resolution, the best resolution is picked (the one that will be
	 * used for fusion, too).
	 *
	 * @param data
	 * 		has all images and transformations
	 * @param viewId
	 * 		which view to check
	 * @param fusedBlock
	 * 		the interval that will be processed (in world coordinates)
	 * @param model
	 * 		the transformation model applied to the View during fusion
	 * @return a list of {@code PrefetchPixel} callables that will each prefetch one cell.
	 */
	public static List< PrefetchPixel< ? > > findOverlappingBlocks(
			final SpimData data,
			final ViewId viewId,
			final Interval fusedBlock,
			final AffineTransform3D model )
	{
		return findOverlappingBlocks(data, viewId, fusedBlock, model, 1 );
	}

	/**
	 * Find cells of the given {@code ViewId} required to produce the given
	 * {@code fusedBlock} interval in world coordinates. If {@code data} is
	 * multi-resolution, the best resolution is picked (the one that will be
	 * used for fusion, too).
	 *
	 * @param data
	 * 		has all images and transformations
	 * @param viewId
	 * 		which view to check
	 * @param model
	 * 		the transformation model applied to the View during fusion
	 * @param fusedBlock
	 * 		the interval that will be processed (in world coordinates)
	 * @param expand
	 * 		how much to expand each block (to avoid rounding errors?)
	 *
	 * @return a list of {@code PrefetchPixel} callables that will each prefetch one cell.
	 */
	public static List< PrefetchPixel< ? > > findOverlappingBlocks(
			final SpimData data,
			final ViewId viewId,
			final Interval fusedBlock,
			final AffineTransform3D model,
			final int expand )
	{
		return findOverlappingBlocks( data, viewId, fusedBlock, model, expand, -1 );
	}

	/**
	 * Find cells of the given {@code ViewId} required to produce the given
	 * {@code fusedBlock} interval in world coordinates, in the image of one
	 * pyramid level: the given one, or the one the fusion opens for {@code model}
	 * ({@code level < 0}; the level is chosen by multiview-reconstruction's
	 * {@code DownsampleTools.openDownsampled2}, which the fusion itself calls,
	 * so the cells are those of the image that is read).
	 * <p>
	 * The image of a sheared (stage-scanned) view is its canvas, which the image
	 * loader assembles from the raw stack below it (every plane shifted by a whole
	 * number of pixels) and pads with zeros. For such a view the cells are those of
	 * the raw image of the level, which are what is read from the container: a cell
	 * is required if one of its planes, where the loader places it in the canvas,
	 * reaches {@code fusedBlock}. The padding has no cells.
	 *
	 * @param data
	 * 		has all images and transformations
	 * @param viewId
	 * 		which view to check
	 * @param fusedBlock
	 * 		the interval that will be processed (in world coordinates)
	 * @param model
	 * 		the transformation model applied to the View during fusion (from the
	 * 		full-resolution pixels of the view to world coordinates)
	 * @param expand
	 * 		how much to expand each block (to avoid rounding errors?)
	 * @param level
	 * 		the pyramid level whose cells are required (0 for an image loader
	 * 		without levels), or a negative number for the level the fusion opens
	 *
	 * @return a list of {@code PrefetchPixel} callables that will each prefetch one cell.
	 */
	public static List< PrefetchPixel< ? > > findOverlappingBlocks(
			final SpimData data,
			final ViewId viewId,
			final Interval fusedBlock,
			final AffineTransform3D model,
			final int expand,
			final int level )
	{
		final List< PrefetchPixel< ? > > prefetch = new ArrayList<>();

		final ImgLoader imgLoader = data.getSequenceDescription().getImgLoader();
		final SetupImgLoader< ? > setupImgLoader = imgLoader.getSetupImgLoader( viewId.getViewSetupId() );
		if ( setupImgLoader == null )
		{
			throw new IllegalArgumentException(
					"failed to find setupImgLoader for " + viewIdToString( viewId ) + " in " + data );
		}

		//final ViewRegistrations registrations = data.getViewRegistrations();
		//final AffineTransform3D model = registrations.getViewRegistration( viewId ).getModel();

		final ImgAndMipmapTransform< ? > best = level < 0 ?
				ImgAndMipmapTransform.forBestResolution( imgLoader, setupImgLoader, viewId, model ) :
				ImgAndMipmapTransform.forLevel( setupImgLoader, viewId.getTimePointId(), level );
		final AffineTransform3D imgToWorld = model.copy();

		imgToWorld.concatenate( best.mipmapTransform );

		// a sheared view: the image of the level is the canvas, the cells that are read are those of the raw image below it
		final ShearGeometry.Level shear = shearOfLevel( imgLoader, viewId, best.level );
		final RandomAccessibleInterval< ? > img = shear == null ? best.img :
				( ( ShearViewerImgLoader ) imgLoader ).getSetupImgLoader( viewId.getViewSetupId() ).getUnderlyingSetupImgLoader().getImage(
						viewId.getTimePointId(),
						( ( ShearViewerImgLoader ) imgLoader ).getSetupImgLoader( viewId.getViewSetupId() ).getUnderlyingLevel( best.level ) );

		RandomAccessible< ? > rai = img;

		// strip one level of IntervalView, if present
		if ( rai instanceof IntervalView )
		{
			rai = ( ( IntervalView< ? > ) rai ).getSource();
		}

		final MixedTransform transformToSource;
		if ( rai instanceof MixedTransformView )
		{
			transformToSource = ( ( MixedTransformView< ? > ) rai ).getTransformToSource();
			rai = ( ( MixedTransformView< ? > ) rai ).getSource();
		}
		else
		{
			transformToSource = null;
		}

		// this failed for the AllenOMEZarrLoader because the RandomAccessibleInterval< ? > img is .view().slice( 4, 0 ).slice( 3, 0 );
		// TODO: I added some copy of the code below that assumes a 128x128x64 blocksize, this should be fixed. But better this than a non-working code ...
		if ( ! ( rai instanceof AbstractCellImg ) )
		{
			// use some random blocksize and fetch for all
			final List<long[][]> grid = Grid.create( new FinalInterval( img ).dimensionsAsLongArray(), new int[] { 128, 128, 64 } );

			final int n = img.numDimensions();
			final BoundingBox cellBBox = new BoundingBox( n );
			final long[] cellMin = cellBBox.corner1;
			final long[] cellMax = cellBBox.corner2;

			final BoundingBox projectedCellBBox;
			final Interval projectedCellInterval;
			final int m = img.numDimensions(); // should be always ==3
			projectedCellBBox = new BoundingBox( m );
			projectedCellInterval = FinalInterval.wrap( projectedCellBBox.corner1, projectedCellBBox.corner2 );

			for ( final long[][] block : grid )
			{
				final long[] offset = block[ 0 ];
				final long[] size = block[ 1 ];

				for ( int d = 0; d < n; ++d )
				{
					cellMin[ d ] = offset[ d ];
					cellMax[ d ] = cellMin[ d ] + size[ d ] - 1;
				}

				if ( shear != null )
				{
					// the cell in the raw image of the level, not expanded
					if ( transformToSource == null )
						expand( cellBBox, 0, projectedCellBBox );
					else
						transform( transformToSource, projectedCellBBox, cellBBox );

					if ( shearedCellOverlaps( projectedCellBBox, img, shear, expand, imgToWorld, fusedBlock ) )
						prefetch.add( new PrefetchPixel<>( rai, cellMin.clone() ) );

					continue;
				}

				if ( transformToSource == null )
				{
					expand( cellBBox, expand, projectedCellBBox );
				}
				else
				{
					transform( transformToSource, projectedCellBBox, cellBBox );
					expand( projectedCellBBox, expand );
				}

				final Interval bounds = Intervals.smallestContainingInterval(
						imgToWorld.estimateBounds( projectedCellInterval ) );

				if ( overlaps( bounds, fusedBlock ) )
				{
					System.out.println( Arrays.toString( offset ) + ", " + Arrays.toString( size ) );

					prefetch.add( new PrefetchPixel<>( rai, cellMin.clone() ) );
				}
			}

			//throw new IllegalArgumentException( "TODO. Handling source types other than CellImg is not implemented yet, rai is=" + rai.getClass().getName() );
		}
		else
		{
			// Brute force search for overlapping cells:
			//
			// For each grid cell, estimate its bounding box in world space and test
			// for intersection with fusedBlock
			//
			// TODO: BigVolumeViewer has a more sophisticated method for
			//       intersecting the View Frustum with the source grid and
			//       determining overlapping cells. This is similar and could be
			//       re-used here to make the search more efficient. It should
			//       provide more accurate results because it uses non-axis aligned
			//       planes for intersection. See class FindRequiredBlocks.
			//
			// TODO: The following works for the hyperslice views currently produced by ZarrImageLoader
			//       (from https://github.com/bigdataviewer/bigdataviewer-omezarr)
			//       However, for the general case, the logic should be inverted:
			//       Project the "fused" bounding box into source coordinates (see
			//       above), because that is well-defined.
			//       In contrast, the code below performs a projection onto the
			//       "fused" hyper-slice, which can lead to non-required blocks
			//       being loaded.
	
			// iterate all cells (intervals) in grid
			final CellGrid grid = ( ( AbstractCellImg< ?, ?, ?, ? > ) rai ).getCellGrid();
	
			final int n = grid.numDimensions();
			final long[] gridPos = new long[ n ];
			final BoundingBox cellBBox = new BoundingBox( n );
			final long[] cellMin = cellBBox.corner1;
			final long[] cellMax = cellBBox.corner2;
	
			final BoundingBox projectedCellBBox;
			final Interval projectedCellInterval;
			final int m = img.numDimensions(); // should be always ==3
			projectedCellBBox = new BoundingBox( m );
			projectedCellInterval = FinalInterval.wrap( projectedCellBBox.corner1, projectedCellBBox.corner2 );
	
			final IntervalIterator gridIter = new LocalizingIntervalIterator( grid.getGridDimensions() );
			while( gridIter.hasNext() )
			{
				gridIter.fwd();
				gridIter.localize( gridPos );
				grid.getCellInterval( gridPos, cellMin, cellMax );

				if ( shear != null )
				{
					// the cell in the raw image of the level, not expanded
					if ( transformToSource == null )
						expand( cellBBox, 0, projectedCellBBox );
					else
						transform( transformToSource, projectedCellBBox, cellBBox );

					if ( shearedCellOverlaps( projectedCellBBox, img, shear, expand, imgToWorld, fusedBlock ) )
						prefetch.add( new PrefetchPixel<>( rai, cellMin.clone() ) );

					continue;
				}
	
				if ( transformToSource == null )
				{
					expand( cellBBox, expand, projectedCellBBox );
				}
				else
				{
					transform( transformToSource, projectedCellBBox, cellBBox );
					expand( projectedCellBBox, expand );
				}
	
				final Interval bounds = Intervals.smallestContainingInterval(
						imgToWorld.estimateBounds( projectedCellInterval ) );
	
				if ( overlaps( bounds, fusedBlock ) )
					prefetch.add( new PrefetchPixel<>( rai, cellMin.clone() ) );
			}
		}
//		prefetch.forEach( System.out::println );
		return prefetch;
	}

	/**
	 * The geometry of a pyramid level of a sheared (stage-scanned) view whose image is not its raw stack: the image
	 * loader for sheared views ({@link ShearViewerImgLoader}) serves the canvas of that level and reads the raw image
	 * below it.
	 *
	 * @param imgLoader the image loader of the dataset
	 * @param viewId the view
	 * @param level the pyramid level, as the image loader of the dataset counts its levels
	 * @return the geometry of the level, or {@code null} if the image of the level is read as it is stored (a view that
	 *         is not sheared, or a level whose planes are not shifted)
	 */
	public static ShearGeometry.Level shearOfLevel( final ImgLoader imgLoader, final ViewId viewId, final int level )
	{
		if ( !( imgLoader instanceof ShearViewerImgLoader ) )
			return null;

		final ShearViewerSetupImgLoader< ?, ? > setupImgLoader = ( ( ShearViewerImgLoader ) imgLoader ).getSetupImgLoader( viewId.getViewSetupId() );

		if ( !setupImgLoader.isSheared() )
			return null;

		final ShearGeometry.Level geometry = setupImgLoader.getLevelGeometry( level );

		return geometry.isIdentity() ? null : geometry;
	}

	/**
	 * Whether a cell of the raw image of a pyramid level of a sheared view is read for an interval in world
	 * coordinates. Plane z of the raw image lies in the image of the view (the canvas of the level) shifted by
	 * {@link ShearGeometry.Level#planeOffset(int, long)}, so the box around a cell of several planes in the canvas is
	 * wider than its data by the integer shear times the number of its planes: that box is the quick test, the planes
	 * of the cell one by one decide.
	 *
	 * @param cell the cell in the pixel coordinates of the raw image of the level (not expanded)
	 * @param rawImage the raw image of the level (its first pixel is raw pixel 0)
	 * @param shear the geometry of the level
	 * @param expand how much to expand the cell in the canvas
	 * @param canvasToWorld from the pixels of the canvas of the level to world coordinates
	 * @param fusedBlock the interval in world coordinates
	 * @return whether a plane of the cell, where it lies in the canvas, reaches the interval
	 */
	private static boolean shearedCellOverlaps(
			final BoundingBox cell,
			final Interval rawImage,
			final ShearGeometry.Level shear,
			final long expand,
			final AffineTransform3D canvasToWorld,
			final Interval fusedBlock )
	{
		final long[] min = new long[ 3 ];
		final long[] max = new long[ 3 ];

		for ( int d = 0; d < 3; ++d )
		{
			min[ d ] = cell.corner1[ d ] - rawImage.min( d );
			max[ d ] = cell.corner2[ d ] - rawImage.min( d );
		}

		final long[] boxMin = new long[ 3 ];
		final long[] boxMax = new long[ 3 ];
		final Interval box = FinalInterval.wrap( boxMin, boxMax );

		// the box around all planes of the cell in the canvas (the shift of a plane is linear in z)
		for ( int d = 0; d < 2; ++d )
		{
			final long o0 = shear.planeOffset( d, min[ 2 ] );
			final long o1 = shear.planeOffset( d, max[ 2 ] );

			boxMin[ d ] = min[ d ] + Math.min( o0, o1 ) - expand;
			boxMax[ d ] = max[ d ] + Math.max( o0, o1 ) + expand;
		}

		boxMin[ 2 ] = min[ 2 ] - expand;
		boxMax[ 2 ] = max[ 2 ] + expand;

		if ( !overlaps( Intervals.smallestContainingInterval( canvasToWorld.estimateBounds( box ) ), fusedBlock ) )
			return false;

		// plane by plane
		for ( long z = min[ 2 ]; z <= max[ 2 ]; ++z )
		{
			for ( int d = 0; d < 2; ++d )
			{
				final long o = shear.planeOffset( d, z );

				boxMin[ d ] = min[ d ] + o - expand;
				boxMax[ d ] = max[ d ] + o + expand;
			}

			boxMin[ 2 ] = z - expand;
			boxMax[ 2 ] = z + expand;

			if ( overlaps( Intervals.smallestContainingInterval( canvasToWorld.estimateBounds( box ) ), fusedBlock ) )
				return true;
		}

		return false;
	}

	/**
	 * Callable that reads one pixel from a {@link RandomAccessible}, for
	 * prefetching. In a cached `CellImg`, this will trigger the loading of the
	 * containing `Cell`. Holding on to the pixel (of type 'T') returned by
	 * 'call()' prevents garbage-collection of the cached 'Cell'!
	 *
	 * @param <T> pixel type of the {@code RandomAccessible}
	 */
	public static class PrefetchPixel< T > implements Callable< Object >
	{
		private final RandomAccessible< T > img;

		private final long[] pos;

		PrefetchPixel( final RandomAccessible< T > img, final long[] pos )
		{
			this.pos = pos;
			this.img = img;
		}

		@Override
		public T call()
		{
			return img.getAt( pos );
		}

		/** @return the image the pixel is read from */
		public RandomAccessible< T > image()
		{
			return img;
		}

		/** @return the position of the pixel that is read: the first pixel of a cell of {@link #image()} (a copy) */
		public long[] position()
		{
			return pos.clone();
		}

		@Override
		public String toString()
		{
			return "PrefetchPixel{" +
					"img=" + img +
					", pos=" + Arrays.toString( pos ) +
					'}';
		}
	}

	private static class ImgAndMipmapTransform< T >
	{
		final RandomAccessibleInterval< T > img;

		final AffineTransform3D mipmapTransform;

		/** the pyramid level of the image, as the image loader counts its levels (0 without levels) */
		final int level;

		private ImgAndMipmapTransform( final RandomAccessibleInterval< T > img, final AffineTransform3D mipmapTransform, final int level )
		{
			this.img = img;
			this.mipmapTransform = mipmapTransform;
			this.level = level;
		}

		/**
		 * The image of the resolution level the fusion opens for a view: chosen and opened by multiview-reconstruction's
		 * {@code DownsampleTools.openDownsampled2}, which the block-based fusion calls itself (through
		 * {@code openDownsampled}). Until 2026-11-17 this class chose the level with a copy of that logic, which
		 * looked at the whole level transform instead of the downsampling factors and could therefore disagree with
		 * the fusion for levels whose transform is not a scaling (the levels of sheared views).
		 */
		@SuppressWarnings( { "unchecked", "rawtypes" } )
		static < T > ImgAndMipmapTransform< T > forBestResolution( final ImgLoader imgLoader, final BasicSetupImgLoader< T > setupImgLoader, final ViewId viewId, final AffineTransform3D sourceToWorld )
		{
			final Pair< RandomAccessibleInterval, AffineTransform3D > opened = DownsampleTools.openDownsampled2( imgLoader, viewId, sourceToWorld, null );

			// if the image loader does not support multi-resolution, the full resolution image
			// was opened and the mipmap transform is the identity
			if ( opened.getB() == null )
				return new ImgAndMipmapTransform<>( opened.getA(), new AffineTransform3D(), 0 );

			// which level that is: the one whose mipmap transform was returned
			int level = 0;

			if ( setupImgLoader instanceof BasicMultiResolutionSetupImgLoader )
			{
				final AffineTransform3D[] mipmapTransforms = ( ( BasicMultiResolutionSetupImgLoader< T > ) setupImgLoader ).getMipmapTransforms();

				for ( int l = 0; l < mipmapTransforms.length; ++l )
					if ( mipmapTransforms[ l ] == opened.getB() || Arrays.equals( mipmapTransforms[ l ].getRowPackedCopy(), opened.getB().getRowPackedCopy() ) )
					{
						level = l;
						break;
					}
			}

			return new ImgAndMipmapTransform<>( opened.getA(), opened.getB(), level );
		}

		/**
		 * The image of a given resolution level and its mipmap transform (level 0: the full resolution image and an
		 * identity mipmap transform if the setupImgLoader does not support multi-resolution).
		 */
		static < T > ImgAndMipmapTransform< T > forLevel( final BasicSetupImgLoader< T > setupImgLoader, final int timepointId, final int level )
		{
			if ( setupImgLoader instanceof BasicMultiResolutionSetupImgLoader )
			{
				final BasicMultiResolutionSetupImgLoader< T > mrSetupImgLoader = ( BasicMultiResolutionSetupImgLoader< T > ) setupImgLoader;

				return new ImgAndMipmapTransform<>(
						mrSetupImgLoader.getImage( timepointId, level ),
						mrSetupImgLoader.getMipmapTransforms()[ level ],
						level );
			}
			else
			{
				return new ImgAndMipmapTransform<>(
						setupImgLoader.getImage( timepointId ),
						new AffineTransform3D(),
						0 );
			}
		}
	}

	/**
	 * Grow {@code BoundingBox} by {@code border} pixels on every side.
	 */
	private static void expand( final BoundingBox bbox, final long border )
	{
		expand( bbox, border, bbox );
	}

	/**
	 * Grow {@code BoundingBox} by {@code border} pixels on every side.
	 */
	private static void expand( final BoundingBox bbox, final long border, final BoundingBox expanded )
	{
		final int n = bbox.numDimensions();
		for ( int d = 0; d < n; ++d )
		{
			expanded.corner1[ d ] = bbox.corner1[ d ] - border;
			expanded.corner2[ d ] = bbox.corner2[ d ] + border;
		}
	}

	/**
	 * Reverse-apply {@code transform} to a target bounding box to obtain a
	 * source bounding box.
	 * <p>
	 * Note that {@code transform} might not be invertible. For example. if
	 * source is a hyper-slice of target, some dimensions of the target vector
	 * are ignored.
	 *
	 * @param transform
	 * 		the transform from target to source.
	 * @param sourceBoundingBox
	 * 		the source bounding box. <em>This is the output and is modified.</em>
	 * @param targetBoundingBox
	 * 		the target bounding box. <em>This is the input and is not modified.</em>
	 */
	private static void transform( final MixedTransform transform, final BoundingBox sourceBoundingBox, final BoundingBox targetBoundingBox )
	{
		assert sourceBoundingBox.numDimensions() == transform.numSourceDimensions();
		assert targetBoundingBox.numDimensions() == transform.numTargetDimensions();
		apply( transform, sourceBoundingBox.corner1, targetBoundingBox.corner1 );
		apply( transform, sourceBoundingBox.corner2, targetBoundingBox.corner2 );
		sourceBoundingBox.orderMinMax();
	}

	/**
	 * Reverse-apply {@code transform} to a target vector to obtain a source vector.
	 * <p>
	 * Note that {@code transform} might not be invertible. For example. if
	 * source is a hyper-slice of target, some dimensions of the target vector
	 * are ignored.
	 *
	 * @param transform
	 * 		transform from source to target.
	 * @param source
	 * 		set this to the source coordinates. <em>This is the output and is modified.</em>
	 * @param target
	 * 		target coordinates. <em>This is the input and is not modified.</em>
	 */
	private static void apply( MixedTransform transform, long[] source, long[] target )
	{
		assert source.length >= transform.numSourceDimensions();
		assert target.length >= transform.numTargetDimensions();
		for ( int d = 0; d < transform.numTargetDimensions(); ++d )
		{
			if ( !transform.getComponentZero( d ) )
			{
				long v = target[ d ] - transform.getTranslation( d );
				source[ transform.getComponentMapping( d ) ] = transform.getComponentInversion( d ) ? -v : v;
			}
		}
	}
}

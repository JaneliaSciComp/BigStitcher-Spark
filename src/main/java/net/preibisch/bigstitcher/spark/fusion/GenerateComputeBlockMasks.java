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
package net.preibisch.bigstitcher.spark.fusion;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;

import ij.ImageJ;
import mpicbg.spim.data.sequence.ViewId;
import net.imglib2.Cursor;
import net.imglib2.FinalInterval;
import net.imglib2.Interval;
import net.imglib2.RandomAccessibleInterval;
import net.imglib2.RealInterval;
import net.imglib2.converter.Converters;
import net.imglib2.img.Img;
import net.imglib2.img.array.ArrayImgs;
import net.imglib2.img.display.imagej.ImageJFunctions;
import net.imglib2.multithreading.SimpleMultiThreading;
import net.imglib2.realtransform.AffineTransform3D;
import net.imglib2.type.numeric.integer.UnsignedByteType;
import net.imglib2.type.numeric.integer.UnsignedShortType;
import net.imglib2.type.numeric.real.FloatType;
import net.imglib2.util.Util;
import net.imglib2.view.Views;
import net.preibisch.bigstitcher.spark.util.ViewUtil;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.fiji.spimdata.ViewExtent;
import net.preibisch.mvrecon.process.validregion.BinaryMask;
import net.preibisch.mvrecon.process.validregion.BlockValidity.Validity;
import net.preibisch.mvrecon.process.validregion.ViewMaskRegion;

/**
 * Renders the coverage mask of one fusion grid block: every output pixel of the block is mapped
 * back into each overlapping view through the inverse of its registration and marked if it falls
 * inside the (optionally offset) extent of at least one view ({@link ViewExtent}): the image box of an
 * ordinary view, the footprint of a sheared (stage-scanned) one, i.e. its raw stack where the image
 * loader places it and not the zero-padded canvas. Backs the {@code --coverageMasks} mode of
 * {@code SparkFusion} ({@code --masks} until 2026-11-17), which writes these masks instead of fused
 * intensities. These are not the per-view input masks of a dataset.
 * <p>
 * The per-view input masks of the dataset ({@code SpimData2.getViewMasks()}: stored masks and box sets) are
 * used: a view that has one covers an output pixel only where, in addition, its mask is valid, by the rule of
 * the fusion with n-linear interpolation (all source pixels of the interpolation are valid: the 2 x 2 x 2
 * pixels of the view around the position; beyond the image the mask continues its border pixels, as the image
 * does). The mask is looked up at full resolution on the pixels of the view as it is loaded
 * ({@link ViewMaskRegion}; for a sheared view its canvas, onto which the mask of the raw stack is re-indexed).
 * The positions are computed in double precision here, the fusion steps along a row in single precision: at
 * positions that fall onto a pixel within rounding the two can differ.
 */
public class GenerateComputeBlockMasks
{
	private final long[] minBB, maxBB;

	private final SpimData2 data;

	private final HashMap< ViewId, AffineTransform3D > registrations;

	private final List< ViewId > overlappingViews;

	private final boolean uint8;

	private final boolean uint16;

	private final double[] maskOffset;

	/**
	 * Creates a mask generator for the given views and output bounding box.
	 *
	 * @param dataLocal the dataset, used to look up the extent of each view
	 * @param registrations transform of each view into the output (world) coordinate system
	 * @param overlappingViews the views whose footprint is painted into the mask
	 * @param minBB min of the fused bounding box in output pixels; grid block offsets are relative to it
	 * @param maxBB max (inclusive) of the fused bounding box in output pixels
	 * @param uint8 if {@code true}, {@link #call} returns an {@link UnsignedByteType} mask (0/255)
	 * @param uint16 if {@code true} (and {@code uint8} is {@code false}), {@link #call} returns an
	 *            {@link UnsignedShortType} mask (0/65535); if both are {@code false} a {@link FloatType}
	 *            mask (0/1) is returned
	 * @param maskOffset per-dimension amount, in raw (non-isotropic) input pixels of a view, by which
	 *            the bounds of the view's extent (its image box, the raw stack of a sheared view) are
	 *            grown (positive) or shrunk (negative) before testing
	 */
	public GenerateComputeBlockMasks(
			final SpimData2 dataLocal,
			final HashMap< ViewId, AffineTransform3D > registrations,
			final List< ViewId > overlappingViews,
			final long[] minBB,
			final long[] maxBB,
			final boolean uint8,
			final boolean uint16,
			final double[] maskOffset )
	{
		this.data = dataLocal;
		this.minBB = minBB;
		this.maxBB = maxBB;
		this.registrations = registrations;
		this.overlappingViews = overlappingViews;
		this.uint8 = uint8;
		this.uint16 = uint16;
		this.maskOffset = maskOffset;
	}

	/**
	 * Computes the mask for one grid block. A pixel is set to the maximum value as soon as one of
	 * the overlapping views contains its inverse-transformed position; all other pixels stay 0.
	 *
	 * @param gridBlock block descriptor: {@code gridBlock[0]} is the block offset relative to
	 *            {@code minBB}, {@code gridBlock[1]} the block size (both in output pixels)
	 * @return the mask as {@link UnsignedByteType} (0/255) if {@code uint8}, as {@link UnsignedShortType}
	 *         (0/65535) if {@code uint16}, otherwise as {@link FloatType} (0/1); in all cases the image
	 *         spans the whole bounding box {@code [minBB, maxBB]} and is zero outside the rendered block
	 */
	public RandomAccessibleInterval call( final long[][] gridBlock )
	{
		final int n = minBB.length;

		// The min coordinates of the block that this job renders (in pixels)
		final long[] superBlockOffset = new long[ n ];
		Arrays.setAll( superBlockOffset, d -> gridBlock[ 0 ][ d ] + minBB[ d ] );

		// The size of the block that this job renders (in pixels)
		final long[] superBlockSize = gridBlock[ 1 ];

		//System.out.println( "Fusing block: offset=" + Util.printCoordinates( gridBlock[0] ) + ", dimension=" + Util.printCoordinates( gridBlock[1] ) );

		// The min grid coordinate of the block that this job renders, in units of the output grid.
		// Note, that the block that is rendered may cover multiple output grid cells.
		//final long[] outputGridOffset = gridBlock[ 2 ];

		// --------------------------------------------------------
		// initialization work that is happening in every job,
		// independent of gridBlock parameters
		// --------------------------------------------------------

		final long[] fusedBlockMin = new long[ n ];
		final long[] fusedBlockMax = new long[ n ];
		final Interval fusedBlock = FinalInterval.wrap( fusedBlockMin, fusedBlockMax );

		// pre-filter views that overlap the superBlock
		Arrays.setAll( fusedBlockMin, d -> superBlockOffset[ d ] );
		Arrays.setAll( fusedBlockMax, d -> superBlockOffset[ d ] + superBlockSize[ d ] - 1 );

		//final List< ViewId > overlappingViews = OverlappingViews.findOverlappingViews( data, viewIds, fusedBlock );

		final Img<UnsignedByteType> img = ArrayImgs.unsignedBytes( fusedBlock.dimensionsAsLongArray() );
		final RandomAccessibleInterval<UnsignedByteType> block = Views.translate( img, fusedBlockMin );

		for ( final ViewId viewId : overlappingViews )
		{
			final Cursor<UnsignedByteType> c = block.localizingCursor();
			final double[] l = new double[ 3 ];

			// where the view has data: its image box, for a sheared view the raw stack and the mapping of the view's
			// pixels (the canvas) into it; never the canvas box
			final ViewExtent extent = ViewUtil.getExtent( data, viewId );
			final Interval dim = extent.box();
			final AffineTransform3D viewToBox = extent.isImageBox() ? null : extent.viewToBox();
			final AffineTransform3D model = registrations.get( viewId );

			// where the view may be used: its mask (stored mask AND box set) on the pixels of the view, if it has one
			final ViewMask viewMask = ViewMask.of( data, viewId, model, fusedBlock );

			// no pixel of the view that this block could see is valid
			if ( viewMask != null && viewMask.nothingValid() )
				continue;

			final double[] min = new double[ 3 ];
			final double[] max = new double[ 3 ];

			Arrays.setAll( min, d -> dim.min( d ) - maskOffset[ d ] );
			Arrays.setAll( max, d -> dim.max( d ) + maskOffset[ d ] );

A:			while ( c.hasNext() )
			{
				final UnsignedByteType t = c.next();

				if ( t.get() > 0 )
					continue;

				c.localize(l);
				model.applyInverse(l, l);

				if ( viewMask != null && !viewMask.isValid( l ) )
					continue;

				if ( viewToBox != null )
					viewToBox.apply(l, l);

				for ( int d = 0; d < 3; ++d )
					if ( l[ d ] < min[ d ] || l[ d ] > max[ d ] )
						continue A;

				t.set( 255 );
			}
		}

		final RandomAccessibleInterval<UnsignedByteType> fullImg =
				Views.interval( Views.extendZero( block ), minBB, maxBB );

		if ( uint8 )
		{
			return fullImg;
			//N5Utils.saveBlock(img, executorVolumeWriter, n5Dataset, gridBlock[2]);
		}
		else if ( uint16 )
		{
			return Converters.convertRAI(
					fullImg,
					(i, o) -> o.setInteger( i.get() > 0 ? 65535 : 0 ),
					new UnsignedShortType());

			//N5Utils.saveBlock(sourceUINT16, executorVolumeWriter, n5Dataset, gridBlock[2]);
		}
		else
		{
			return Converters.convertRAI(
					fullImg,
					(i, o) -> o.set( i.get() > 0 ? 1.0f : 0.0f ),
					new FloatType());

			//N5Utils.saveBlock(sourceFloat, executorVolumeWriter, n5Dataset, gridBlock[2]);
		}
	}

	/**
	 * The mask of one view (its stored mask AND its box set) for one fused block: the part of the mask that the
	 * block can see, read once, and the test of the fusion for a position in the pixels of the view.
	 */
	static class ViewMask
	{
		/** the pixels of the view the block can see, clamped to the image (the mask continues its border pixels) */
		private final long[] min, max;

		/** the mask on those pixels (0 = invalid), {@code null} if all of them are valid or none is */
		private final byte[] values;

		private final boolean allValid;

		private final int w, h;

		private ViewMask( final long[] min, final long[] max, final byte[] values, final boolean allValid )
		{
			this.min = min;
			this.max = max;
			this.values = values;
			this.allValid = allValid;
			this.w = ( int ) ( max[ 0 ] - min[ 0 ] + 1 );
			this.h = ( int ) ( max[ 1 ] - min[ 1 ] + 1 );
		}

		/**
		 * @param data the dataset (its masks)
		 * @param viewId the view
		 * @param model the transformation of the pixels of the view (as it is loaded, full resolution) to the fused image
		 * @param fusedBlock the block of the fused image
		 * @return the mask of the view for the block, {@code null} if the view has no mask
		 */
		static ViewMask of( final SpimData2 data, final ViewId viewId, final AffineTransform3D model, final Interval fusedBlock )
		{
			if ( !data.getViewMasks().hasMask( viewId ) )
				return null;

			final Interval image = new FinalInterval( ViewUtil.getDimensions( data, viewId ) );

			final BinaryMask mask = ViewMaskRegion.onLevel(
					data.getViewMasks(),
					viewId,
					data.getSequenceDescription().getViewDescription( viewId ).getViewSetup(),
					new double[] { 1, 1, 1 },
					image.dimensionsAsLongArray() );

			if ( mask == null )
				return null;

			// the pixels of the view around the positions of the block: the 2 x 2 x 2 pixels of every position
			final RealInterval bounds = model.inverse().estimateBounds( fusedBlock );
			final long[] min = new long[ 3 ];
			final long[] max = new long[ 3 ];

			for ( int d = 0; d < 3; ++d )
			{
				min[ d ] = clamp( ( long ) Math.floor( bounds.realMin( d ) ) - 1, image.max( d ) );
				max[ d ] = clamp( ( long ) Math.floor( bounds.realMax( d ) ) + 2, image.max( d ) );
			}

			final Interval pixels = new FinalInterval( min, max );
			final Validity validity = mask.validity( pixels );

			if ( validity != Validity.MIXED )
				return new ViewMask( min, max, null, validity == Validity.ALL_VALID );

			return new ViewMask( min, max, mask.read( pixels ), false );
		}

		private static long clamp( final long value, final long max )
		{
			return Math.max( 0, Math.min( max, value ) );
		}

		/** @return whether no pixel of the view that the block can see is valid */
		boolean nothingValid()
		{
			return values == null && !allValid;
		}

		/**
		 * @param position a position in the pixels of the view (as it is loaded, full resolution)
		 * @return whether all pixels of the view that the n-linear interpolation at that position reads are valid
		 */
		boolean isValid( final double[] position )
		{
			if ( values == null )
				return allValid;

			final long x0 = ( long ) Math.floor( position[ 0 ] );
			final long y0 = ( long ) Math.floor( position[ 1 ] );
			final long z0 = ( long ) Math.floor( position[ 2 ] );

			for ( long z = z0; z <= z0 + 1; ++z )
				for ( long y = y0; y <= y0 + 1; ++y )
					for ( long x = x0; x <= x0 + 1; ++x )
						if ( values[ ( int ) ( ( index( z, 2 ) * h + index( y, 1 ) ) * w + index( x, 0 ) ) ] == 0 )
							return false;

			return true;
		}

		/** the index of a pixel in the part of the mask that was read; a pixel beyond it is its border pixel */
		private long index( final long p, final int d )
		{
			return Math.max( min[ d ], Math.min( max[ d ], p ) ) - min[ d ];
		}
	}
}

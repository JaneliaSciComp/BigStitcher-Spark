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

/**
 * Renders the coverage mask of one fusion grid block: every output pixel of the block is mapped
 * back into each overlapping view through the inverse of its registration and marked if it falls
 * inside the (optionally offset) extent of at least one view ({@link ViewExtent}): the image box of an
 * ordinary view, the footprint of a sheared (stage-scanned) one, i.e. its raw stack where the image
 * loader places it and not the zero-padded canvas. Backs the {@code --coverageMasks} mode of
 * {@code SparkFusion} ({@code --masks} until 2026-11-17), which writes these masks instead of fused
 * intensities. These are not the per-view input masks of a dataset.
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
}

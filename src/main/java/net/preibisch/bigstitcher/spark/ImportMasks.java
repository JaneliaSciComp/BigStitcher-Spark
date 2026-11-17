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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import mpicbg.spim.data.sequence.ViewId;
import net.imglib2.FinalRealInterval;
import net.imglib2.RealInterval;
import net.preibisch.bigstitcher.spark.abstractcmdline.AbstractSelectableViews;
import net.preibisch.mvrecon.fiji.plugin.Import_Masks;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.fiji.spimdata.XmlIoSpimData2;
import net.preibisch.mvrecon.fiji.spimdata.boundingbox.BoundingBox;
import net.preibisch.mvrecon.fiji.spimdata.imgloaders.splitting.SplitViewerImgLoader;
import net.preibisch.mvrecon.fiji.spimdata.masks.MaskBox;
import net.preibisch.mvrecon.fiji.spimdata.masks.MaskStore;
import net.preibisch.mvrecon.fiji.spimdata.masks.MaskTools;
import net.preibisch.mvrecon.fiji.spimdata.masks.StoredMask;
import net.preibisch.mvrecon.fiji.spimdata.masks.StoredMask.Plane;
import picocli.CommandLine;
import picocli.CommandLine.Option;

/**
 * Command-line tool for the masks of the views of a BigStitcher project ({@code SpimData2.getViewMasks()}): it does
 * headless what multiview-reconstruction's "Import masks (OME-Zarr)" ({@link Import_Masks}) and the "Masks" menu of its
 * explorer do, with the same code ({@link MaskTools}). A view has one mask: a stored mask, a set of boxes, or both
 * (the stored mask AND the boxes); a pixel of the view is used only where its mask is valid, wherever masks are
 * supported ({@code detect-interestpoints}, {@code fusion}).
 * <ul>
 * <li>{@code --mask}: imports masks that were made elsewhere (OME-Zarr images or Zarr arrays, 3D or 2D; 0 = invalid,
 * anything else = valid) and assigns them to the selected views: one for all, one per channel or one per view by a
 * pattern of paths. A mask is copied into {@code masks.zarr} next to the XML with every value that is not 0 as 255 and
 * with coarser levels made with AND for the image pyramids of its views, unless it lies there already as a mask
 * written by this software. A stored mask the selected views had is replaced, their boxes are kept.</li>
 * <li>{@code --addBox} / {@code --subtractBox}: adds an additive (valid inside) or subtractive (invalid inside) box
 * in the pixel coordinates of the stored image of each selected view.</li>
 * <li>{@code --addWorldBox} / {@code --subtractWorldBox}: adds a box that is given in world coordinates (or a
 * bounding box of the project by its name); every view gets it behind the transformation of its pixels to world
 * coordinates as the view is registered now, frozen, so that the box stays on the data of the view when the view is
 * registered again.</li>
 * <li>{@code --remove} / {@code --removeBoxes}: removes the masks (or only the boxes) of the selected views. The
 * data of a stored mask stays in {@code masks.zarr}.</li>
 * </ul>
 * What is asked for in one call is done in this order: remove, import, boxes. Without any of it the masks of the
 * selected views are listed. The XML is saved unless {@code --dryRun} is set (then nothing is copied either). Masks
 * are defined on the stored image of a view at full resolution: for a sheared (stage-scanned) view that is its raw
 * stack, not the padded image the dataset serves. Not a Spark job: a mask is copied by the driver.
 */
public class ImportMasks extends AbstractSelectableViews
{
	private static final long serialVersionUID = 4126071658421093715L;

	/** How the masks of {@code --mask} are assigned to the selected views. */
	public enum Assign
	{
		/** one mask for all selected views: a path without a placeholder */
		ALL,

		/** one mask per channel: a path with {@code {c}} */
		PER_CHANNEL,

		/** one mask per view: a path with placeholders */
		PER_VIEW
	}

	/** What a mask of {@code --mask} is: 3D, or 2D in a plane (it is then constant along the third axis). */
	public enum MaskPlane
	{
		/** 3D, or 2D in the plane that the names of its two axes say */
		AUTO( null ),

		/** 3D */
		XYZ( Plane.XYZ ),

		/** 2D in XY, constant along z */
		XY( Plane.XY ),

		/** 2D in XZ, constant along y */
		XZ( Plane.XZ ),

		/** 2D in YZ, constant along x */
		YZ( Plane.YZ );

		final Plane plane;

		MaskPlane( final Plane plane )
		{
			this.plane = plane;
		}
	}

	@Option(names = { "-m", "--mask" }, description = "path of the mask to import and assign to the selected views: a Zarr container, or a group in one (e.g. /data/all.zarr/tissue), "
			+ "holding an OME-Zarr image (its finest level is taken) or a Zarr array, 3D or 2D, of the size of the stored image of its view(s) (for a sheared view the raw stack) or of that size divided by --maskDownsampling; "
			+ "0 = invalid, anything else = valid. For one mask per channel or per view it is a pattern: {c} channel id, {t} timepoint id, {s} view setup id, {a} angle id, {i} illumination id, {x} tile id; "
			+ "a repeated letter pads with zeros ({ccc} gives 003), e.g. /data/masks/tissue_ch{c}.zarr. Views whose paths are the same share one mask. Every mask is copied into masks.zarr next to the XML, "
			+ "unless it lies there already as a mask written by this software (then it is only assigned).")
	private String mask = null;

	@Option(names = { "--assign" }, description = "how the masks are assigned: ALL (one mask for all selected views, a path without placeholder), PER_CHANNEL (a path with {c} and no other placeholder) "
			+ "or PER_VIEW (a path with placeholders); a path that does not fit is refused (default: what the placeholders of --mask say)")
	private Assign assign = null;

	@Option(names = { "--maskPlane" }, description = "what the masks are: AUTO (3D, or 2D in the plane that the names of the two axes of the mask say), XYZ (3D), or 2D in XY, XZ or YZ; "
			+ "a 2D mask is constant along its third axis (default: AUTO)")
	private MaskPlane maskPlane = MaskPlane.AUTO;

	@Option(names = { "--maskDownsampling" }, description = "the downsampling (x,y,z) of the stored image at which the masks are defined, whole numbers, e.g. 4,4,1 for a mask of a quarter of the size in x and y (default: 1,1,1)")
	private String maskDownsampling = "1,1,1";

	@Option(names = { "--addBox" }, description = "add an additive box to the masks of the selected views (a view without a mask gets one): the pixels inside are valid, and once a view has an additive box, "
			+ "pixels outside all of its additive boxes are not. Six values minX,minY,minZ,maxX,maxY,maxZ (bounds inclusive) in the pixel coordinates of the stored image of each view at full resolution "
			+ "(for a sheared view its raw stack); -inf, inf or * leave a bound open, e.g. --addBox '*,*,3,*,*,15' for the planes 3 to 15. Repeat the option for several boxes.")
	private List< String > addBoxes = null;

	@Option(names = { "--subtractBox" }, description = "add a subtractive box to the masks of the selected views: the pixels inside are invalid. Given as --addBox, e.g. --subtractBox '0,0,*,20,*,*' for a strip. Repeat the option for several boxes.")
	private List< String > subtractBoxes = null;

	@Option(names = { "--addWorldBox" }, description = "add an additive box that is given in world (global) coordinates: six values minX,minY,minZ,maxX,maxY,maxZ (bounds inclusive; -inf, inf or * leave a bound open), "
			+ "or the name of a bounding box of the project. Every selected view gets the box behind the transformation of its pixels to world coordinates as it is registered now, "
			+ "so the box stays on the data of the view when the view is registered again. Repeat the option for several boxes.")
	private List< String > addWorldBoxes = null;

	@Option(names = { "--subtractWorldBox" }, description = "add a subtractive box that is given in world (global) coordinates, as --addWorldBox: the pixels inside are invalid. Repeat the option for several boxes.")
	private List< String > subtractWorldBoxes = null;

	@Option(names = { "--remove" }, description = "remove the masks of the selected views: their boxes and the assignment of their stored masks (the data of a stored mask stays in masks.zarr). "
			+ "Done first if a new mask or boxes are given in the same call.")
	private boolean remove = false;

	@Option(names = { "--removeBoxes" }, description = "remove all boxes from the masks of the selected views; their stored masks are kept. Done first if boxes are given in the same call.")
	private boolean removeBoxes = false;

	@Override
	public Void call() throws Exception
	{
		this.setRegion();

		// what can be checked without the dataset, before anything is loaded or changed
		final long[] downsampling = parseDownsampling( maskDownsampling );
		final List< MaskBox > boxes = new ArrayList<>();

		for ( final String box : orEmpty( addBoxes ) )
			boxes.add( new MaskBox( parseBounds( box, "--addBox", true ), parseBounds( box, "--addBox", false ), true, null ) );

		for ( final String box : orEmpty( subtractBoxes ) )
			boxes.add( new MaskBox( parseBounds( box, "--subtractBox", true ), parseBounds( box, "--subtractBox", false ), false, null ) );

		final Assign assignment = mask == null ? null : assign != null ? assign : assignment( mask );

		if ( mask != null )
		{
			final String wrong = Import_Masks.checkPath( mask, assignment.ordinal() );

			if ( wrong != null )
				throw new IllegalArgumentException( wrong );
		}

		final SpimData2 dataGlobal = this.loadSpimData2();

		if ( dataGlobal == null )
			return null;

		final ArrayList< ViewId > viewIdsGlobal = this.loadViewIds( dataGlobal );

		if ( viewIdsGlobal == null || viewIdsGlobal.size() == 0 )
			return null;

		// the boxes in world coordinates: six values, or a bounding box of the project (before anything is changed);
		// first the additive ones, then the subtractive ones
		final List< RealInterval > worldBoxes = new ArrayList<>();

		for ( final String box : orEmpty( addWorldBoxes ) )
			worldBoxes.add( worldBox( dataGlobal, box, "--addWorldBox" ) );

		final int numAdditiveWorldBoxes = worldBoxes.size();

		for ( final String box : orEmpty( subtractWorldBoxes ) )
			worldBoxes.add( worldBox( dataGlobal, box, "--subtractWorldBox" ) );

		final boolean adds = mask != null || !boxes.isEmpty() || !worldBoxes.isEmpty();

		// what the mask of a part of a view is has not been defined (split-images refuses a dataset with masks)
		if ( adds && dataGlobal.getSequenceDescription().getImgLoader() instanceof SplitViewerImgLoader )
			throw new IllegalArgumentException( "This is a split dataset (split-images): masks on split views are not supported yet. Nothing was changed." );

		if ( !adds && !remove && !removeBoxes )
		{
			list( dataGlobal, viewIdsGlobal );
			System.out.println( "Nothing to do: give --mask, --addBox, --subtractBox, --addWorldBox, --subtractWorldBox, --remove or --removeBoxes." );
			return null;
		}

		// 1. remove
		if ( remove )
			System.out.println( "Removed the masks of " + MaskTools.removeMasks( dataGlobal, viewIdsGlobal ) + " of the " + viewIdsGlobal.size() + " selected view(s) (stored masks stay in " + MaskStore.CONTAINER + ")." );
		else if ( removeBoxes )
			System.out.println( "Removed the boxes of " + MaskTools.removeBoxes( dataGlobal, viewIdsGlobal ) + " of the " + viewIdsGlobal.size() + " selected view(s) (their stored masks are kept)." );

		// 2. import
		if ( mask != null )
		{
			System.out.println( "Importing masks for " + viewIdsGlobal.size() + " view(s) from '" + mask + "' (" + assignment + ", " + ( maskPlane == MaskPlane.AUTO ? "3D or 2D by the axes of the mask" : maskPlane.name() ) +
					", downsampling " + Arrays.toString( downsampling ) + ") ..." );

			if ( dryRun )
			{
				// which masks the views would get; nothing is read or copied
				final Map< String, Integer > paths = new LinkedHashMap<>();

				for ( final ViewId viewId : viewIdsGlobal )
					paths.merge( MaskTools.resolve( mask, dataGlobal, viewId ), 1, Integer::sum );

				paths.forEach( ( path, n ) -> System.out.println( "  " + n + " view(s): " + path ) );
			}
			else
			{
				try
				{
					final Map< String, StoredMask > imported = MaskTools.importMasks( dataGlobal, viewIdsGlobal, mask, maskPlane.plane, downsampling );

					System.out.println( "Imported " + imported.size() + " mask(s) for " + viewIdsGlobal.size() + " view(s)." );
				}
				catch ( final IllegalArgumentException | IllegalStateException e )
				{
					// masks of a pattern that were imported before the one that failed stay in masks.zarr, unused
					throw new IllegalArgumentException( "Could not import the mask(s): " + e.getMessage() + " The XML was not changed.", e );
				}
			}
		}

		// 3. boxes
		for ( final MaskBox box : boxes )
		{
			MaskTools.addBox( dataGlobal, viewIdsGlobal, box );
			System.out.println( "Added the " + box + " (pixels of the stored image of each view) to the masks of " + viewIdsGlobal.size() + " view(s)." );
		}

		for ( int i = 0; i < worldBoxes.size(); ++i )
		{
			final RealInterval box = worldBoxes.get( i );
			final boolean additive = i < numAdditiveWorldBoxes;

			MaskTools.addWorldBox( dataGlobal, viewIdsGlobal, box, additive );
			System.out.println( "Added the " + ( additive ? "additive" : "subtractive" ) + " box " + Arrays.toString( box.minAsDoubleArray() ) + " - " + Arrays.toString( box.maxAsDoubleArray() ) +
					" (world coordinates, frozen with the current registration of each view) to the masks of " + viewIdsGlobal.size() + " view(s)." );
		}

		list( dataGlobal, viewIdsGlobal );

		if ( !dryRun )
		{
			System.out.println( "Saving XML ..." );
			new XmlIoSpimData2().save( dataGlobal, xmlURI );
		}
		else
		{
			System.out.println( "Dry run: nothing was copied or saved." );
		}

		return null;
	}

	private static List< String > orEmpty( final List< String > list )
	{
		return list == null ? Collections.emptyList() : list;
	}

	/** prints the masks of views, per mask definition with the number of views that use it */
	protected static void list( final SpimData2 data, final List< ViewId > viewIds )
	{
		final List< String > lines = MaskTools.describe( data, viewIds );

		if ( lines.isEmpty() )
			System.out.println( "None of the " + viewIds.size() + " selected view(s) has a mask." );
		else
			lines.forEach( line -> System.out.println( "Mask of " + line ) );
	}

	/**
	 * How masks are assigned if it is not said: by the placeholders of the path.
	 *
	 * @param path the path of a mask, or a pattern of paths ({@code MaskTools.resolve})
	 * @return {@link Assign#ALL} for a path without a placeholder, {@link Assign#PER_CHANNEL} for one whose only
	 *         placeholder is the channel, otherwise {@link Assign#PER_VIEW}
	 */
	public static Assign assignment( final String path )
	{
		if ( !path.matches( ".*\\{(t+|s+|c+|a+|i+|x+)\\}.*" ) )
			return Assign.ALL;

		return path.matches( ".*\\{(t+|s+|a+|i+|x+)\\}.*" ) ? Assign.PER_VIEW : Assign.PER_CHANNEL;
	}

	/**
	 * @param downsampling three whole numbers of at least 1, comma-separated
	 * @return the downsampling (x, y, z) of a mask
	 */
	public static long[] parseDownsampling( final String downsampling )
	{
		final String[] tokens = downsampling.trim().split( "\\s*,\\s*" );
		final long[] factors = new long[ 3 ];

		try
		{
			if ( tokens.length != 3 )
				throw new NumberFormatException();

			for ( int d = 0; d < 3; ++d )
				if ( ( factors[ d ] = Long.parseLong( tokens[ d ] ) ) < 1 )
					throw new NumberFormatException();
		}
		catch ( final NumberFormatException e )
		{
			throw new IllegalArgumentException( "--maskDownsampling needs three whole numbers of at least 1 (x,y,z), e.g. 4,4,1; got '" + downsampling + "'." );
		}

		return factors;
	}

	/**
	 * The lower or the upper bounds of a box that is given as {@code minX,minY,minZ,maxX,maxY,maxZ}; {@code -inf},
	 * {@code inf} (also {@code -Infinity}, {@code Infinity}) or {@code *} leave a bound open.
	 *
	 * @param box the six values, comma-separated
	 * @param option the option the box was given with, for the message
	 * @param min whether the lower bounds are asked for, otherwise the upper ones
	 * @return the three bounds; an open one is {@code Double.NEGATIVE_INFINITY} (lower) or {@code Double.POSITIVE_INFINITY}
	 */
	public static double[] parseBounds( final String box, final String option, final boolean min )
	{
		final String[] tokens = box.trim().split( "\\s*,\\s*", -1 );
		final String expected = option + " needs six values minX,minY,minZ,maxX,maxY,maxZ (numbers; -inf, inf or * for an open bound), with every min not above its max; got '" + box + "'.";

		if ( tokens.length != 6 )
			throw new IllegalArgumentException( expected );

		final double[] bounds = new double[ 3 ];

		for ( int d = 0; d < 3; ++d )
		{
			final double lower = parseBound( tokens[ d ], true, expected );
			final double upper = parseBound( tokens[ d + 3 ], false, expected );

			if ( lower > upper )
				throw new IllegalArgumentException( expected );

			bounds[ d ] = min ? lower : upper;
		}

		return bounds;
	}

	private static double parseBound( final String token, final boolean lower, final String expected )
	{
		final String t = token.trim().toLowerCase();

		if ( t.equals( "*" ) || t.isEmpty() )
			return lower ? Double.NEGATIVE_INFINITY : Double.POSITIVE_INFINITY;

		final double value;

		if ( t.equals( "-inf" ) || t.equals( "-infinity" ) )
			value = Double.NEGATIVE_INFINITY;
		else if ( t.equals( "inf" ) || t.equals( "+inf" ) || t.equals( "infinity" ) || t.equals( "+infinity" ) )
			value = Double.POSITIVE_INFINITY;
		else
		{
			try
			{
				value = Double.parseDouble( t );
			}
			catch ( final NumberFormatException e )
			{
				throw new IllegalArgumentException( expected );
			}
		}

		// an open bound is open towards its own side only
		if ( Double.isNaN( value ) || value == ( lower ? Double.POSITIVE_INFINITY : Double.NEGATIVE_INFINITY ) )
			throw new IllegalArgumentException( expected );

		return value;
	}

	/**
	 * A box in world coordinates: six values, or a bounding box of the project by its name.
	 *
	 * @param data the dataset (its bounding boxes)
	 * @param box {@code minX,minY,minZ,maxX,maxY,maxZ} (see {@link #parseBounds}), or the name of a bounding box
	 * @param option the option the box was given with, for the message
	 * @return the box (bounds inclusive)
	 */
	protected static RealInterval worldBox( final SpimData2 data, final String box, final String option )
	{
		for ( final BoundingBox boundingBox : data.getBoundingBoxes().getBoundingBoxes() )
			if ( boundingBox.getTitle().equals( box.trim() ) )
				return new FinalRealInterval( boundingBox.minAsDoubleArray(), boundingBox.maxAsDoubleArray() );

		if ( box.split( "," ).length != 6 )
		{
			final List< String > names = new ArrayList<>();
			data.getBoundingBoxes().getBoundingBoxes().forEach( b -> names.add( "'" + b.getTitle() + "'" ) );

			throw new IllegalArgumentException( option + " needs six values minX,minY,minZ,maxX,maxY,maxZ in world coordinates (numbers; -inf, inf or * for an open bound) or the name of a bounding box of the project (" +
					( names.isEmpty() ? "it has none" : String.join( ", ", names ) ) + "); got '" + box + "'." );
		}

		return new FinalRealInterval( parseBounds( box, option, true ), parseBounds( box, option, false ) );
	}

	public static void main( final String... args )
	{
		System.out.println( Arrays.toString( args ) );
		System.exit( new CommandLine( new ImportMasks() ).execute( args ) );
	}
}

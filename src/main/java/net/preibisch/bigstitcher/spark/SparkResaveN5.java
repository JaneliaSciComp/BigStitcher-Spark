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

import java.io.File;
import java.io.Serializable;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.stream.Collectors;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.bigdataviewer.n5.N5CloudImageLoader;
import org.janelia.saalfeldlab.n5.Compression;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.N5Writer;
import org.janelia.saalfeldlab.n5.universe.StorageFormat;

import bdv.ViewerImgLoader;
import bdv.img.n5.N5ImageLoader;
import mpicbg.spim.data.sequence.SequenceDescription;
import mpicbg.spim.data.sequence.ViewId;
import mpicbg.spim.data.sequence.ViewSetup;
import net.imglib2.util.Util;
import net.imglib2.util.ValuePair;
import net.preibisch.bigstitcher.spark.CreateFusionContainer.Compressions;
import net.preibisch.bigstitcher.spark.abstractcmdline.AbstractBasic;
import net.preibisch.bigstitcher.spark.util.Import;
import net.preibisch.bigstitcher.spark.util.N5Util;
import net.preibisch.bigstitcher.spark.util.RetryTrackerSpark;
import net.preibisch.bigstitcher.spark.util.Spark;
import net.preibisch.mvrecon.fiji.plugin.resave.ParametersResaveN5Api;
import net.preibisch.mvrecon.fiji.plugin.resave.Resave_HDF5;
import net.preibisch.mvrecon.fiji.plugin.resave.Resave_N5Api;
import net.preibisch.mvrecon.fiji.plugin.resave.ShearPyramid;
import net.preibisch.mvrecon.fiji.plugin.resave.ShearResave;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.fiji.spimdata.XmlIoSpimData2;
import net.preibisch.mvrecon.fiji.spimdata.actionhistory.ActionHistoryRecorder;
import net.preibisch.mvrecon.fiji.spimdata.imgloaders.AllenOMEZarrLoader;
import net.preibisch.mvrecon.fiji.spimdata.imgloaders.AllenOMEZarrLoader.OMEZARREntry;
import net.preibisch.mvrecon.fiji.spimdata.imgloaders.shear.ShearViewerImgLoader;
import net.preibisch.mvrecon.fiji.spimdata.shear.Shear;
import net.preibisch.mvrecon.process.n5api.N5ApiTools;
import net.preibisch.mvrecon.process.n5api.N5ApiTools.MultiResolutionLevelInfo;
import net.preibisch.mvrecon.process.n5api.SpimData2Tools;
import picocli.CommandLine;
import picocli.CommandLine.Option;
import util.URITools;

/**
 * Spark command-line tool that re-saves all views of a dataset into one N5, Zarr v2 or (optionally
 * sharded) Zarr v3 container ({@code --storage}, {@code --n5Path}) with a multi-resolution pyramid
 * ({@code --downsampling}, proposed automatically if not given). Full-resolution blocks are copied from
 * the original image loader and each lower level is computed from the previous one, both as Spark
 * tasks with retries for failed blocks. Finally a new XML ({@code --xmlout}) that points to the new
 * container is written. A task loads its compute block into memory before writing it (the virtual
 * Bio-Formats file-list loader caches one plane, streaming would re-read every plane for every block;
 * {@code --no-preloadComputeBlocks} streams), and datasets of the views that already exist in the
 * container stop the run unless {@code --overwriteExistingDatasets} deletes them first.
 *
 * <p>
 * Sheared (stage-scanned) stacks: with {@code --shearX} / {@code --shearY} (and {@code --planeSpacing}) the view
 * setups named there become sheared, exactly as in multiview-reconstruction's {@code Resave_N5Api.resaveN5}
 * ({@link ShearResave}): their raw stacks are saved as they are, with resolution levels that follow the rule for
 * sheared stacks ({@link ShearPyramid}; a given {@code --downsampling} is checked against it), and the new XML serves
 * them through a {@link ShearViewerImgLoader} around the loader of the new container, with the shear on the view
 * setups, the level-0 canvas as their size, the plane spacing as their z voxel size and the leftover shear in their
 * calibration. Interest points, point spread functions, bounding boxes and stitching results of those views are not
 * carried over, which needs {@code --dropExistingContent} if there are any. View setups that are sheared already are
 * read below that loader, so their raw stacks are saved again (never the canvas), and keep their shear. Without
 * sheared view setups nothing of this applies.
 * </p>
 */
public class SparkResaveN5 extends AbstractBasic implements Callable<Void>, Serializable
{
	/*
	-x '/Users/preibischs/Documents/Microscopy/Stitching/Truman/testspark/dataset.xml'
	-xo '/Users/preibischs/Documents/Microscopy/Stitching/Truman/testspark/dataset-n5.xml'
	-ds '1,1,1; 2,2,1; 4,4,1; 8,8,2'
	*/

	// TOOD: there is a bug:
	// -x s3://janelia-bigstitcher-spark/Stitching/dataset.xml -xo /Users/preibischs/SparkTest/Stitching/dataset.xml
	// sets the wrong path for the N5:
	// file:/Users/preibischs/workspace/BigStitcher-Spark/file:/Users/preibischs/SparkTest/Stitching-fromcloud/dataset.n5
	
	private static final long serialVersionUID = 1890656279324908516L;

	@Option(names = { "-xo", "--xmlout" }, required = false, description = "path to the output BigStitcher xml, e.g. /home/project-n5.xml or s3://myBucket/dataset.xml (default: overwrite input and keep a backup ~1)")
	private String xmlOutURIString = null;

	private URI xmlOutURI = null;

	@Option(names = {"-s", "--storage"}, defaultValue = "ZARR", showDefaultValue = CommandLine.Help.Visibility.ALWAYS,
			description = "Dataset storage type: N5, ZARR2 (Zarr v2), or ZARR (Zarr v3 with sharding support, default)")
	private StorageFormat storageFormat = StorageFormat.ZARR;

	@Option(names = "--blockSize", description = "blockSize, you can use smaller blocks for HDF5 (default: 128,128,64)")
	private String blockSizeString = "128,128,64";

	@Option(names = "--blockScale", description = "how many blocks to use for a single processing step, e.g. 4,4,1 means for blockSize 128,128,32 that each spark thread writes 512,512,32; also serves as shard size factor when ZARR v3 sharding is enabled (default: 16,16,1)")
	private String blockScaleString = "16,16,1";

	@Option(names = { "-ds", "--downsampling" }, description = "downsampling pyramid (must contain full res 1,1,1 that is always created), e.g. 1,1,1; 2,2,1; 4,4,1; 8,8,2 (default: automatically computed)")
	private String downsampling = null;

	@Option(names = {"-c", "--compression"}, defaultValue = "Zstandard", showDefaultValue = CommandLine.Help.Visibility.ALWAYS,
			description = "Dataset compression")
	private Compressions compression = null;

	@Option(names = {"-cl", "--compressionLevel" }, description = "compression level, if supported by the codec (default: gzip 1, Zstandard 3, xz 6)")
	private Integer compressionLevel = null;

	@Option(names = { "-o", "--n5Path" }, description = "N5/OME-ZARR path for saving, (default: 'folder of the xml'/dataset.n5 or e.g. s3://myBucket/data.n5)")
	private String n5PathURIString = null;

	@Option(names = { "--useSharding" },
		description = "Enable Zarr v3 sharding using blockScale as shard size factor (default: enabled for ZARR v3, disabled for N5/ZARR v2)")
	private Boolean useSharding = null; // null = auto-detect

	@Option(names = { "--overwriteExistingDatasets" }, description = "delete the datasets of the views to re-save that already exist in the container (e.g. from an interrupted run) before writing; without it existing datasets stop the resaving (default: false)")
	private boolean overwriteExistingDatasets = false;

	// picocli: a negatable option whose default is true must be declared by its negated name, otherwise --no-X leaves the default and --X turns it off
	@Option(names = { "--no-preloadComputeBlocks" }, negatable = true, description = "stream the compute blocks from the image loader instead of loading each one (blockSize x blockScale) into memory before writing it; preloading (the default) lets virtual image loaders (e.g. the Bio-Formats based file list, which caches one plane) read every plane once instead of once per block and needs the memory of one compute block per Spark task")
	private boolean preloadComputeBlocks = true;

	// sheared (stage-scanned) stacks; the form of the values is the one multiview-reconstruction's action history renders (ActionToSparkCli, ShearResave.formatPerSetup)
	@Option(names = { "--shearX" }, description = "sheared (stage-scanned) stacks: the shear along x in raw pixels per plane as <view setups>=<value>, the view setups as ids and ranges separated by commas, e.g. --shearX 0-1=13.52; repeat the option for other values (--shearX 0-1=13.52 --shearX 2,5=6.23), just a value (--shearX 13.52) stands for all view setups. Raw pixel (x,y,z) belongs at x + shear * z, a negative shear is for the opposite scan direction (shear = stage step * sin(angle between scan direction and optical axis) / pixel size). The raw stacks are saved as they are; the new XML shifts every plane by whole pixels when it loads them and keeps the rest of the shear in the calibration. View setups that are not named are not sheared (default: none)")
	private List< String > shearX = null;

	@Option(names = { "--shearY" }, description = "sheared (stage-scanned) stacks: the shear along y in raw pixels per plane, in the form of --shearX, e.g. --shearY 0-3=-6.23 (default: none)")
	private List< String > shearY = null;

	@Option(names = { "--planeSpacing" }, description = "sheared (stage-scanned) stacks: the distance of two planes along the optical axis (stage step * cos(angle between scan direction and optical axis)), which becomes the z voxel size of the view setups, in the form of --shearX, e.g. --planeSpacing 0-1=0.549; only for view setups that get a shear in this run (default: the z voxel size is kept)")
	private List< String > planeSpacing = null;

	@Option(names = { "--dropExistingContent" }, description = "sheared (stage-scanned) stacks: re-save although the views that become sheared have interest points (with their correspondences and embeddings), point spread functions, bounding boxes or stitching results. These refer to the unsheared images and are not carried over to the new XML (the input XML is not changed); without this option they stop the resaving (default: false)")
	private boolean dropExistingContent = false;

	@Override
	public Void call() throws Exception
	{
		this.setRegion();

		/*
		Exception in thread "main" java.lang.IllegalAccessError: tried to access method com.google.common.collect.ImmutableList$Builder.<init>(I)V from class com.google.common.collect.Streams
		at com.google.common.collect.Streams.concat(Streams.java:204)
		at org.janelia.saalfeldlab.n5.universe.metadata.ome.ngff.v04.coordinateTransformations.TransformationUtils.tranformsToAffine(TransformationUtils.java:27)
		at org.janelia.saalfeldlab.n5.universe.metadata.ome.ngff.v04.OmeNgffMultiScaleMetadata.buildMetadata(OmeNgffMultiScaleMetadata.java:159)
		at org.janelia.saalfeldlab.n5.universe.metadata.ome.ngff.v04.OmeNgffMultiScaleMetadata.<init>(OmeNgffMultiScaleMetadata.java:101)
		at org.janelia.saalfeldlab.n5.universe.metadata.ome.ngff.v04.OmeNgffMultiScaleMetadata.<init>(OmeNgffMultiScaleMetadata.java:91)
		at net.preibisch.mvrecon.fiji.spimdata.imgloaders.OMEZarrAttibutes.createOMEZarrMetadata(OMEZarrAttibutes.java:128)
		at net.preibisch.mvrecon.process.n5api.N5ApiTools.setupBdvDatasetsOMEZARR(N5ApiTools.java:422)
		at net.preibisch.bigstitcher.spark.SparkResaveN5.lambda$call$1(SparkResaveN5.java:219)
		*/

		/*
		local: 
		com.google.common.collect.ImmutableList: file:/home/preibischs@hhmi.org/.m2/repository/com/google/guava/guava/33.3.1-jre/guava-33.3.1-jre.jar
		com.google.common.collect.Streams: file:/home/preibischs@hhmi.org/.m2/repository/com/google/guava/guava/33.3.1-jre/guava-33.3.1-jre.jar
		*/

		/*
		cluster:
		com.google.common.collect.ImmutableList: file:/misc/local/spark-3.4.1/jars/guava-14.0.1.jar
		com.google.common.collect.Streams: file:/groups/scicompsoft/home/preibischs/Keller/BigStitcher-Spark-0.1.0-SNAPSHOT.jar
		*/

		System.out.println( "com.google.common.collect.ImmutableList: " +  com.google.common.collect.ImmutableList.class.getProtectionDomain().getCodeSource().getLocation() );
		System.out.println( "com.google.common.collect.Streams: " + com.google.common.collect.Streams.class.getProtectionDomain().getCodeSource().getLocation() );
		//System.exit( 0 );

		final SpimData2 dataGlobal = this.loadSpimData2();

		if ( dataGlobal == null )
			return null;

		if ( xmlOutURIString == null )
			xmlOutURIString = xmlURIString;

		xmlOutURI = URITools.toURI( xmlOutURIString );
		System.out.println( "xmlout: " + xmlOutURI );

		// process all views
		final ArrayList< ViewId > viewIdsGlobal = Import.getViewIds( dataGlobal );

		if ( viewIdsGlobal.size() == 0 )
		{
			throw new IllegalArgumentException( "No views to resave." );
		}
		else
		{
			System.out.println( "Following ViewIds will be resaved: ");
			for ( final ViewId v : viewIdsGlobal )
				System.out.print( "[" + v.getTimePointId() + "," + v.getViewSetupId() + "] " );
			System.out.println();
		}

		// sheared (stage-scanned) stacks, as multiview-reconstruction's Resave_N5Api.resaveN5: the view setups that become
		// sheared in this resave (none in an ordinary resave); everything is checked before the container is touched
		final TreeSet< Integer > setupIdsGlobal = new TreeSet<>();
		viewIdsGlobal.forEach( viewId -> setupIdsGlobal.add( viewId.getViewSetupId() ) );

		final Map< Integer, double[] > shear = shear( perSetup( shearX, setupIdsGlobal, "--shearX" ), perSetup( shearY, setupIdsGlobal, "--shearY" ) );
		final Map< Integer, Double > spacing = perSetup( planeSpacing, setupIdsGlobal, "--planeSpacing" );

		final String shearError = ShearResave.validate( dataGlobal, viewIdsGlobal, shear, spacing );

		if ( shearError != null )
			throw new IllegalArgumentException( shearError );

		final Map< Integer, double[] > newShears = ShearResave.newShears( dataGlobal, viewIdsGlobal, shear );

		// what refers to the pixel grid of the views that become sheared is not carried over: only with --dropExistingContent
		if ( !newShears.isEmpty() )
		{
			final List< String > content = ShearResave.existingContent( dataGlobal, viewIdsGlobal, newShears.keySet() );

			if ( !content.isEmpty() )
			{
				final String message = "The views that become sheared have content that refers to their unsheared images and is not carried over to the sheared dataset: " + String.join( "; ", content ) + ".";

				if ( !dropExistingContent )
					throw new IllegalStateException( message + " Run with --dropExistingContent to re-save without it, or re-save a dataset that does not have it yet." );

				System.out.println( message + " It is dropped (--dropExistingContent); the input XML is not changed." );
			}
		}

		// whether the dataset that is written has sheared view setups: those that become sheared and those that are already
		final boolean sheared = !newShears.isEmpty() || Shear.anySheared( N5ApiTools.assembleViewSetups( dataGlobal, viewIdsGlobal ) );

		// the dataset that is written. Without sheared view setups the dataset as it was loaded (as always); otherwise what
		// Resave_N5Api.resaveN5 makes: the dataset of the views that are resaved, with new view setups (shear, canvas size,
		// plane spacing) and registrations (calibration with the leftover shear) for the views that become sheared
		final SpimData2 dataOut;

		if ( !sheared )
			dataOut = dataGlobal;
		else if ( newShears.isEmpty() )
			dataOut = SpimData2Tools.reduceSpimData2( dataGlobal, new ArrayList<>( viewIdsGlobal ) );
		else
			dataOut = ShearResave.shearedDataset( SpimData2Tools.reduceSpimData2( dataGlobal, new ArrayList<>( viewIdsGlobal ) ), newShears, spacing );

		if ( dataOut == null )
			throw new IllegalStateException( "Could not assemble the dataset of the views that are resaved." );

		ShearResave.describe( dataGlobal.getSequenceDescription().getViewSetupsOrdered(), newShears, spacing ).forEach( line -> System.out.println( "Sheared stacks: " + line ) );

		// estimate or read downsampling factors (with sheared view setups z joins late, see ShearPyramid)
		final int[][] downsamplings;

		if ( this.downsampling != null )
			downsamplings = Import.csvStringToDownsampling( this.downsampling );
		else if ( sheared )
			downsamplings = N5ApiTools.mipMapInfoToDownsamplings( ShearPyramid.proposeMipmaps( dataOut.getSequenceDescription().getViewSetupsOrdered() ) );
		else
			downsamplings = N5ApiTools.mipMapInfoToDownsamplings( Resave_HDF5.proposeMipmaps( N5ApiTools.assembleViewSetups(dataGlobal, viewIdsGlobal) ) );

		// sheared stacks: no level may average planes that are more than half a pixel apart at that level
		final String levelError = sheared ? ShearPyramid.check( downsamplings, dataOut.getSequenceDescription().getViewSetupsOrdered() ) : null;

		if ( levelError != null )
			throw new IllegalArgumentException( levelError );

		// Determine default output filename based on storage format
		final String defaultFilename = storageFormat == StorageFormat.N5 ? "dataset.n5" : "dataset.ome.zarr";
		final URI n5PathURI = URITools.toURI( this.n5PathURIString == null ? URITools.appendName( URITools.getParentURI( xmlOutURI ), defaultFilename ) : n5PathURIString );
		final Compression compression = N5Util.getCompression( this.compression, this.compressionLevel );

		final int[] blockSize = Import.csvStringToIntArray(blockSizeString);
		final int[] blockScale = Import.csvStringToIntArray(blockScaleString);

		final int[] computeBlockSize = new int[] {
				blockSize[0] * blockScale[ 0 ],
				blockSize[1] * blockScale[ 1 ],
				blockSize[2] * blockScale[ 2 ] };

		// Auto-detect sharding based on storage format (enabled for ZARR v3, disabled for N5/ZARR2)
		if ( useSharding == null )
			useSharding = (storageFormat == StorageFormat.ZARR);

		// Validate: sharding only for ZARR v3
		if ( useSharding && storageFormat != StorageFormat.ZARR )
		{
			System.out.println( "WARNING: Sharding only supported for ZARR v3. Disabling sharding." );
			useSharding = false;
		}

		// Calculate shard size (shard size = blockSize * blockScale when sharding is enabled)
		final int[] shardSize;
		if ( useSharding )
		{
			shardSize = new int[] {
				blockSize[0] * blockScale[0],
				blockSize[1] * blockScale[1],
				blockSize[2] * blockScale[2]
			};
			System.out.println( "Sharding enabled. Shard size: " + Util.printCoordinates( shardSize ) + " (blockSize * blockScale)" );
			System.out.println( "Note: For Zarr v3 sharding, computeBlockSize equals shardSize for shard-aware writing." );
		}
		else
		{
			shardSize = null;
			System.out.println( "Sharding disabled." );
		}
		//final N5Writer n5 = new N5FSWriter(n5Path);
		final N5Writer n5Writer = URITools.instantiateN5Writer( storageFormat, n5PathURI );

		System.out.println( "Compression: " + this.compression );
		System.out.println( "Compression level: " + ( compressionLevel == null ? "default" : compressionLevel ) );
		System.out.println( "N5/ZARR block size=" + Util.printCoordinates( blockSize ) );
		System.out.println( "Compute/Shard block size=" + Util.printCoordinates( computeBlockSize ) );
		System.out.println( "Setting up XML at: " + xmlOutURI );
		System.out.println( "Setting up N5 writing to basepath: " + n5PathURI );

		// datasets of the views to re-save that already exist in the container (e.g. from an interrupted run): creating them
		// again fails, so stop with a clear message, or delete only those views' groups (--overwriteExistingDatasets)
		final List< ViewId > existingViews = new ArrayList<>();

		for ( final ViewId viewId : viewIdsGlobal )
			if ( N5ApiTools.existsBDVView( n5Writer, viewId, storageFormat ) )
				existingViews.add( new ViewId( viewId.getTimePointId(), viewId.getViewSetupId() ) );

		final String existingList = existingViews.stream().limit( 10 ).map( v -> N5ApiTools.createBDVViewGroup( v, storageFormat ) ).collect( Collectors.joining( ", " ) ) + ( existingViews.size() > 10 ? ", ..." : "" );

		if ( !existingViews.isEmpty() && !overwriteExistingDatasets )
		{
			n5Writer.close();
			throw new IllegalStateException( existingViews.size() + " of the " + viewIdsGlobal.size() + " views to re-save already exist in " + n5PathURI + " (" + existingList + "). Run with --overwriteExistingDatasets to delete them first, or delete them yourself." );
		}

		// all ViewSetupIds (needed to create N5 datasets)
		final HashMap<Integer, long[]> dimensions =
				N5ApiTools.assembleDimensions( dataGlobal, viewIdsGlobal );

		// all grids across all ViewId's
		final List<long[][]> gridS0 =
				viewIdsGlobal.stream().map( viewId ->
						N5ApiTools.assembleJobs(
								viewId,
								dimensions.get( viewId.getViewSetupId() ),
								blockSize,
								computeBlockSize ) ).flatMap(List::stream).collect( Collectors.toList() );

		final Map<Integer, DataType> dataTypes =
				N5ApiTools.assembleDataTypes( dataGlobal, dimensions.keySet() );

		// the downsampling factors (estimated or read above)
		if ( !Import.testFirstDownsamplingIsPresent( downsamplings ) )
			throw new RuntimeException( "First downsampling step must be full resolution [1,1,...1], stopping." );

		System.out.println( "Downsamplings: " + Arrays.deepToString( downsamplings ) );

		if ( dryRun )
		{
			if ( !existingViews.isEmpty() )
				System.out.println( "Would delete the existing datasets of " + existingViews.size() + " view(s) in " + n5PathURI + ": " + existingList );

			System.out.println( "This is a dry-run, stopping here.");
			return null;
		}

		if ( !existingViews.isEmpty() )
		{
			System.out.println( "Deleting existing datasets of " + existingViews.size() + " view(s) in " + n5PathURI + ": " + existingList );

			for ( final ViewId viewId : existingViews )
				N5ApiTools.removeBDVView( n5Writer, viewId, storageFormat );
		}

		// the view setups of the dataset that is written: the z voxel size of a view setup that becomes sheared can be its
		// plane spacing (looked up here: the view descriptions of a new sequence description are created on first use,
		// which must not happen in the parallel stream below)
		final Map< Integer, ? extends ViewSetup > viewSetupsOut = dataOut.getSequenceDescription().getViewSetups();

		// create all datasets and write BDV metadata for all ViewIds (including downsampling) in parallel
		long time = System.currentTimeMillis();

		// TODO: is this map serializable?
		final Map< ViewId, MultiResolutionLevelInfo[] > viewIdToMrInfo =
				viewIdsGlobal.parallelStream().map( viewId ->
				{
					final MultiResolutionLevelInfo[] mrInfo;

					if ( storageFormat == StorageFormat.N5 )
					{
						mrInfo = N5ApiTools.setupBdvDatasetsN5(
								n5Writer,
								viewId,
								dataTypes.get( viewId.getViewSetupId() ),
								dimensions.get( viewId.getViewSetupId() ),
								compression,
								blockSize,
								downsamplings );
					}
					else
					{
						System.out.println( Arrays.toString( blockSize ) );
						
						mrInfo = N5ApiTools.setupBdvDatasetsOMEZARR_ResaveRaw(
								n5Writer,
								viewId,
								dataTypes.get( viewId.getViewSetupId() ),
								dimensions.get( viewId.getViewSetupId() ),
								viewSetupsOut.get( viewId.getViewSetupId() ).getVoxelSize().dimensionsAsDoubleArray(), // resolutionS0
								viewSetupsOut.get( viewId.getViewSetupId() ).getVoxelSize().unit(), // resolutionUnit
								compression,
								blockSize,
								downsamplings,
								useSharding,
								shardSize );
					}

					return new ValuePair<>(
						new ViewId( viewId.getTimePointId(), viewId.getViewSetupId() ), // viewId is actually a ViewDescripton object, thus not serializable
						mrInfo );
				}).collect(Collectors.toMap( e -> e.getA(), e -> e.getB() ));

		System.out.println( "Created BDV-metadata, took " + (System.currentTimeMillis() - time ) + " ms." );
		System.out.println( "Number of compute blocks = " + gridS0.size() );

		// memory needed to preload the largest compute block, per Spark task (on top of what a task needs anyway)
		final long maxComputeBlockBytes = gridS0.stream().mapToLong( gb ->
				Arrays.stream( gb[ 1 ] ).reduce( 1, ( a, b ) -> a * b ) * N5ApiTools.bytesPerPixel( dataTypes.get( N5ApiTools.gridBlockToViewId( gb ).getViewSetupId() ) ) ).max().orElse( 0 );

		if ( preloadComputeBlocks )
			System.out.println( "Preloading compute blocks into memory: up to " + ParametersResaveN5Api.memoryString( maxComputeBlockBytes ) + " per Spark task (times the concurrent tasks of an executor); --no-preloadComputeBlocks streams them instead, which is slow for virtual (e.g. Bio-Formats file-list) loaders." );
		else
			System.out.println( "Streaming compute blocks from the image loader (--no-preloadComputeBlocks): slow for virtual (e.g. Bio-Formats file-list) loaders, every plane is re-read for every block." );

		final SparkConf conf = new SparkConf().setAppName("SparkResaveN5");

		if ( localSparkBindAddress )
		{
			conf.set("spark.driver.bindAddress", "127.0.0.1");
			conf.set("spark.driver.host", "localhost");
			org.apache.spark.util.Utils.setCustomHostname("localhost");
		}

		//System.exit( 0 );
		
		final JavaSparkContext sc = new JavaSparkContext(conf);
		sc.setLogLevel("ERROR");

		//
		// Save s0 level
		//
		time = System.currentTimeMillis();

		final RetryTrackerSpark<long[][]> retryTracker =
				RetryTrackerSpark.forGridBlocks("s0 n5-api dataset resaving", gridS0.size());

		do
		{
			if (!retryTracker.beginAttempt())
			{
				System.out.println( "Stopping." );
				System.exit( 1 );
			}

			final JavaRDD<long[][]> rdds0 = sc.parallelize( gridS0, Math.min( Spark.maxPartitions, gridS0.size() ) );
			final boolean preload = preloadComputeBlocks;

			final JavaRDD<long[][]> rdds0Result = rdds0.map( gridBlock ->
			{
				final SpimData2 dataLocal = Spark.getSparkJobSpimData2(xmlURI);
				final N5Writer n5Lcl = URITools.instantiateN5Writer( storageFormat, n5PathURI );

				N5ApiTools.resaveS0Block(
						dataLocal,
						n5Lcl,
						storageFormat,
						dataTypes.get( N5ApiTools.gridBlockToViewId( gridBlock ).getViewSetupId() ),
						N5ApiTools.gridToDatasetBdv( 0, storageFormat ), // a function mapping the gridblock to the dataset name for level 0 and N5
						gridBlock,
						preload ); // the compute block in memory first: a virtual loader reads every plane once, not once per N5 block

				n5Lcl.close();

				return gridBlock.clone();
			});

			rdds0Result.cache();
			rdds0Result.count();

			// extract all blocks that failed
			final Set<long[][]> failedBlocksSet =
					retryTracker.processWithSpark( rdds0Result, gridS0 );

			// Use RetryTracker to handle retry counting and removal
			if (!retryTracker.processFailures(failedBlocksSet))
			{
				System.out.println( "Stopping." );
				System.exit( 1 );
			}

			// Update grid for next iteration with remaining failed blocks
			gridS0.clear();
			gridS0.addAll(failedBlocksSet);
		}
		while ( gridS0.size() > 0 );

		System.out.println( "Resaved " + (storageFormat == StorageFormat.N5 ? "N5 s0" : "OME-ZARR 0") + "-level, took: " + (System.currentTimeMillis() - time ) + " ms." );

		//
		// Save remaining downsampling levels (s1 ... sN)
		//
		for ( int level = 1; level < downsamplings.length; ++level )
		{
			final int s = level;

			//mrInfo.dimensions, mrInfo.blockSize, mrInfo.blockSize
			final List<long[][]> allBlocks =
					viewIdsGlobal.stream().map( viewId ->
							N5ApiTools.assembleJobs(
									viewId,
									viewIdToMrInfo.get(viewId)[s] )).flatMap(List::stream).collect( Collectors.toList() );

			System.out.println( "Downsampling level " + (storageFormat == StorageFormat.N5 ? "s" : "") + s + "... " );
			System.out.println( "Number of compute blocks: " + allBlocks.size() );

			final RetryTrackerSpark<long[][]> retryTrackerDS =
					RetryTrackerSpark.forGridBlocks( "s" + s +" n5-api dataset resaving", allBlocks.size());

			final long timeS = System.currentTimeMillis();

			do
			{
				if (!retryTrackerDS.beginAttempt())
				{
					System.out.println( "Stopping." );
					System.exit( 1 );
				}

				final JavaRDD<long[][]> rddsN = sc.parallelize(allBlocks, Math.min( Spark.maxPartitions, allBlocks.size() ) );
	
	
				final JavaRDD<long[][]> rdds0Result = rddsN.map( gridBlock ->
				{
					final N5Writer n5Lcl = URITools.instantiateN5Writer( storageFormat, n5PathURI );

					if ( storageFormat == StorageFormat.N5 )
					{
						N5ApiTools.writeDownsampledBlock(
								n5Lcl,
								viewIdToMrInfo.get( N5ApiTools.gridBlockToViewId( gridBlock ) )[ s ], //N5ResaveTools.gridToDatasetBdv( s, StorageType.N5 ),
								viewIdToMrInfo.get( N5ApiTools.gridBlockToViewId( gridBlock ) )[ s - 1 ],//N5ResaveTools.gridToDatasetBdv( s - 1, StorageType.N5 ),
								gridBlock );
					}
					else
					{
						N5ApiTools.writeDownsampledBlock5dOMEZARR(
								n5Lcl,
								viewIdToMrInfo.get( N5ApiTools.gridBlockToViewId( gridBlock ) )[ s ], //N5ResaveTools.gridToDatasetBdv( s, StorageType.N5 ),
								viewIdToMrInfo.get( N5ApiTools.gridBlockToViewId( gridBlock ) )[ s - 1 ],//N5ResaveTools.gridToDatasetBdv( s - 1, StorageType.N5 ),
								gridBlock,
								0,
								0 );
					}
	
					n5Lcl.close();

					return gridBlock.clone();
				});

				rdds0Result.cache();
				rdds0Result.count();

				// extract all blocks that failed
				final Set<long[][]> failedBlocksSet =
						retryTrackerDS.processWithSpark( rdds0Result, allBlocks );

				// Use RetryTracker to handle retry counting and removal
				if (!retryTrackerDS.processFailures(failedBlocksSet))
				{
					System.out.println( "Stopping." );
					System.exit( 1 );
				}

				// Update grid for next iteration with remaining failed blocks
				allBlocks.clear();
				allBlocks.addAll(failedBlocksSet);

			} while ( allBlocks.size() > 0 );

			System.out.println( "Resaved " + (storageFormat == StorageFormat.N5 ? "N5 s" : "OME-ZARR ") + s + " level, took: " + (System.currentTimeMillis() - timeS ) + " ms." );
		}

		sc.close();

		System.out.println( "resaved successfully." );

		// things look good, let's save the new XML
		System.out.println( "Saving new xml to: " + xmlOutURI );

		// the dataset that is written (the dataset that was loaded, unless it has sheared view setups, see above)
		final SequenceDescription sequenceOut = dataOut.getSequenceDescription();

		if ( storageFormat == StorageFormat.N5 && URITools.isFile( n5PathURI ))
		{
			// with sheared view setups from the File, as Resave_N5Api (the XML then names the container "name.n5/" instead of "name.n5")
			sequenceOut.setImgLoader( sheared ?
					new N5ImageLoader( new File( URITools.fromURI( n5PathURI ) ), sequenceOut ) :
					new N5ImageLoader( n5PathURI, sequenceOut));
		}
		else if ( storageFormat == StorageFormat.N5 )
		{
			sequenceOut.setImgLoader(
					new N5CloudImageLoader( null, n5PathURI, sequenceOut)); // null is OK because the instance is not used now
		}
		else
		{
			final Map< ViewId, OMEZARREntry > viewIdToPath = new HashMap<>();

			viewIdToMrInfo.forEach( (viewId, mrInfo ) ->
				viewIdToPath.put(
						viewId,
						new OMEZARREntry( mrInfo[ 0 ].dataset.substring(0,  mrInfo[ 0 ].dataset.lastIndexOf( "/" ) ), new int[] { 0, 0 } ) )
			);

			// the format of the container (ZARR or ZARR2), as Resave_N5Api: the loader opens it, and the XML records the Zarr version
			sequenceOut.setImgLoader(
					new AllenOMEZarrLoader( n5PathURI, storageFormat, sequenceOut, viewIdToPath ));
		}

		if ( sheared )
		{
			// sheared views (those that became sheared and those that were): the container holds their raw stacks, the
			// dataset serves them re-indexed through the loader that wraps the one of the container
			sequenceOut.setImgLoader( new ShearViewerImgLoader( (ViewerImgLoader)sequenceOut.getImgLoader(), sequenceOut ) );

			dataOut.setBasePathURI( URITools.getParentURINoEx( xmlOutURI ) );

			// the record multiview-reconstruction's resave writes, with the shear the views got; it must never abort a
			// resave whose images are written
			try
			{
				recordResave( dataOut, viewIdsGlobal, n5PathURI, blockSize, blockScale, downsamplings, compression, newShears, spacing );
			}
			catch ( final Throwable t )
			{
				System.out.println( "[ActionHistory] failed to record 'resave': " + t );
			}
		}

		new XmlIoSpimData2().save( dataOut, xmlOutURI );

		n5Writer.close();

		Thread.sleep( 100 );
		System.out.println( "Resaved project, in total took: " + (System.currentTimeMillis() - time ) + " ms." );
		System.out.println( "done." );

		return null;
	}

	/**
	 * Reads the values of {@code --shearX}, {@code --shearY} or {@code --planeSpacing}: every value is
	 * {@code <view setups>=<value>} with the view setups as ids and ranges separated by commas ({@code 0-3,8=13.52}),
	 * or just a value for all view setups; the form multiview-reconstruction's action history renders
	 * ({@link ShearResave#formatPerSetup(Map)}, read by {@link ShearResave#parsePerSetup(String, Collection)}).
	 *
	 * @param values the values of the (repeatable) option, null if it was not given
	 * @param setupIds the ids of the view setups that are resaved
	 * @param option the name of the option, for the messages
	 * @return view setup id to value, ordered by id (empty if the option was not given)
	 * @throws IllegalArgumentException if a value cannot be read, or names a view setup twice or one that is not resaved
	 */
	public static Map< Integer, Double > perSetup( final List< String > values, final Collection< Integer > setupIds, final String option )
	{
		if ( values == null || values.isEmpty() )
			return new TreeMap<>();

		final Map< Integer, Double > perSetup;

		try
		{
			perSetup = ShearResave.parsePerSetup( String.join( ";", values ), setupIds );
		}
		catch ( final IllegalArgumentException e )
		{
			throw new IllegalArgumentException( option + ": " + e.getMessage() );
		}

		for ( final int setupId : perSetup.keySet() )
			if ( !setupIds.contains( setupId ) )
				throw new IllegalArgumentException( option + " names view setup " + setupId + ", which is not among the view setups that are resaved (" + setupIds + ")." );

		return perSetup;
	}

	/**
	 * @param shearX view setup id to the shear along x in raw pixels per plane
	 * @param shearY view setup id to the shear along y in raw pixels per plane
	 * @return view setup id to the nominal shear (sx, sy) of every view setup that is named in one of the two (0 along
	 *         the axis it is not named for), as {@code ParametersResaveN5Api.shear} takes it
	 */
	public static Map< Integer, double[] > shear( final Map< Integer, Double > shearX, final Map< Integer, Double > shearY )
	{
		final TreeMap< Integer, double[] > shear = new TreeMap<>();

		shearX.forEach( ( setupId, sx ) -> shear.computeIfAbsent( setupId, id -> new double[ 2 ] )[ 0 ] = sx );
		shearY.forEach( ( setupId, sy ) -> shear.computeIfAbsent( setupId, id -> new double[ 2 ] )[ 1 ] = sy );

		return shear;
	}

	/**
	 * Records the resave of a dataset with sheared view setups in its action history, with the keys of
	 * multiview-reconstruction's {@code Resave_N5Api.resaveN5} (which {@code ActionToSparkCli} renders as the options
	 * of this command), the shear the view setups got in this resave among them ({@link Resave_N5Api#recordShear}).
	 */
	private void recordResave(
			final SpimData2 dataOut,
			final List< ViewId > viewIds,
			final URI n5PathURI,
			final int[] blockSize,
			final int[] blockScale,
			final int[][] downsamplings,
			final Compression compression,
			final Map< Integer, double[] > newShears,
			final Map< Integer, Double > planeSpacing )
	{
		final LinkedHashMap< String, String > params = ActionHistoryRecorder.params();
		ActionHistoryRecorder.put( params, "inputXml", xmlURI );
		ActionHistoryRecorder.put( params, "n5Path", n5PathURI );
		// Zarr v3 embeds the SpimData JSON into the container, see Resave_N5Api
		if ( storageFormat != StorageFormat.ZARR )
			ActionHistoryRecorder.put( params, "xmlOut", xmlOutURI );
		ActionHistoryRecorder.put( params, "storage", storageFormat );
		ActionHistoryRecorder.put( params, "blockSize", ActionHistoryRecorder.csv( blockSize ) );
		ActionHistoryRecorder.put( params, "blockScale", ActionHistoryRecorder.csv( blockScale ) );
		// with sheared views always what was written: their levels follow a rule of their own, see ShearPyramid
		ActionHistoryRecorder.put( params, "downsampling", Arrays.stream( downsamplings ).map( ActionHistoryRecorder::csv ).collect( Collectors.joining( ";" ) ) );
		ActionHistoryRecorder.put( params, "compression", ActionHistoryRecorder.sparkCompression( compression ) );
		ActionHistoryRecorder.put( params, "useSharding", useSharding );
		Resave_N5Api.recordShear( params, newShears, planeSpacing, dropExistingContent );

		final ArrayList< ViewId > views = new ArrayList<>();
		viewIds.forEach( viewId -> views.add( new ViewId( viewId.getTimePointId(), viewId.getViewSetupId() ) ) );

		ActionHistoryRecorder.record( dataOut, "resave", SparkResaveN5.class.getName(), params, views, "resave:" + n5PathURI );
	}

	public static void main(final String... args) {

		System.out.println(Arrays.toString(args));

		System.exit(new CommandLine(new SparkResaveN5()).execute(args));
	}

}

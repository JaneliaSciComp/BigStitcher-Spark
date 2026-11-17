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
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import mpicbg.models.AbstractModel;
import mpicbg.models.Affine3D;
import mpicbg.models.Model;
import mpicbg.models.RigidModel3D;
import mpicbg.models.Tile;
import mpicbg.models.TranslationModel3D;
import mpicbg.spim.data.registration.ViewRegistration;
import mpicbg.spim.data.sequence.ViewId;
import net.imglib2.multithreading.SimpleMultiThreading;
import net.imglib2.realtransform.AffineTransform3D;
import net.imglib2.util.Pair;
import net.imglib2.util.ValuePair;
import net.preibisch.bigstitcher.spark.abstractcmdline.AbstractRegistration;
import net.preibisch.bigstitcher.spark.util.Import;
import net.preibisch.bigstitcher.spark.util.ViewUtil;
import net.preibisch.legacy.mpicbg.PointMatchGeneric;
import net.preibisch.mvrecon.fiji.plugin.interestpointregistration.global.GlobalOptimizationParameters;
import net.preibisch.mvrecon.fiji.plugin.interestpointregistration.global.GlobalOptimizationParameters.GlobalOptType;
import net.preibisch.mvrecon.fiji.plugin.interestpointregistration.parameters.AdvancedRegistrationParameters;
import net.preibisch.mvrecon.fiji.plugin.interestpointregistration.parameters.BasicRegistrationParameters.RegistrationType;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.fiji.spimdata.ViewExtent;
import net.preibisch.mvrecon.fiji.spimdata.XmlIoSpimData2;
import net.preibisch.mvrecon.fiji.spimdata.interestpoints.CorrespondingInterestPoints;
import net.preibisch.mvrecon.fiji.spimdata.interestpoints.InterestPoints;
import net.preibisch.mvrecon.fiji.spimdata.interestpoints.InterestPoint;
import net.preibisch.mvrecon.fiji.spimdata.stitchingresults.PairwiseStitchingResult;
import net.preibisch.mvrecon.process.interestpointregistration.TransformationTools;
import net.preibisch.mvrecon.process.interestpointregistration.global.GlobalOpt;
import net.preibisch.mvrecon.process.interestpointregistration.global.GlobalOptIterative;
import net.preibisch.mvrecon.process.interestpointregistration.global.GlobalOptTwoRound;
import net.preibisch.mvrecon.process.interestpointregistration.global.convergence.ConvergenceStrategy;
import net.preibisch.mvrecon.process.interestpointregistration.global.convergence.SimpleIterativeConvergenceStrategy;
import net.preibisch.mvrecon.process.interestpointregistration.global.linkremoval.MaxErrorLinkRemoval;
import net.preibisch.mvrecon.process.interestpointregistration.global.pointmatchcreating.PointMatchCreator;
import net.preibisch.mvrecon.process.interestpointregistration.global.pointmatchcreating.strong.ImageCorrelationPointMatchCreator;
import net.preibisch.mvrecon.process.interestpointregistration.global.pointmatchcreating.strong.InterestPointMatchCreator;
import net.preibisch.mvrecon.process.interestpointregistration.global.pointmatchcreating.weak.MetaDataWeakLinkFactory;
import net.preibisch.mvrecon.process.interestpointregistration.pairwise.PairwiseResult;
import net.preibisch.mvrecon.process.interestpointregistration.pairwise.constellation.PairwiseSetup;
import net.preibisch.mvrecon.process.interestpointregistration.pairwise.constellation.Subset;
import net.preibisch.mvrecon.process.interestpointregistration.pairwise.constellation.grouping.Group;
import net.preibisch.mvrecon.process.interestpointregistration.pairwise.constellation.overlap.SimpleBoundingBoxOverlap;
import picocli.CommandLine;
import picocli.CommandLine.Option;

/**
 * Command-line tool that runs the global optimization ("solve") of a BigStitcher dataset, turning pairwise
 * links between views into one transformation per view. The links come either from corresponding interest
 * points ({@code -s IP}, one or more labels with weights) or from the pairwise stitching results stored in
 * the XML ({@code -s STITCHING}). Views can be grouped (illuminations, channels, tiles) or split per
 * timepoint; the independent registration subsets and the default fixed views are determined exactly like
 * in the GUI, and one of the {@link GlobalOpt}, {@link GlobalOptIterative} or {@link GlobalOptTwoRound}
 * variants is run. Optionally the result of every subset is mapped back onto a reference view
 * ({@code --enableMapbackViews}, requires {@code --disableFixedViews}). The solved transformations are
 * appended to the views' {@link ViewRegistration}s and, unless {@code --dryRun} is set, the XML is saved.
 */
public class Solver extends AbstractRegistration
{
	/*
	-x '/Users/preibischs/Documents/Microscopy/SPIM/HisYFP-SPIM/Spark_test_tp/dataset.xml'
	-l beadsSpark3
	--method ONE_ROUND_SIMPLE
	-rtp ALL_TO_ALL
	-s IP
	--splitTimepoints
	--dryRun
	*/
	private static final long serialVersionUID = 5220898723968914742L;

	/** Where the pairwise links for the solve come from. */
	public enum SolverSource
	{
		/** Corresponding interest points of the given {@code --label}(s). */
		IP,
		/** Pairwise stitching results (image-correlation shifts) stored in the XML. */
		STITCHING
	};

	/** Whether the views are pre-aligned before the global optimization starts. */
	public enum PreAlign { PREALIGN, NO_PREALIGN };

	public ArrayList< ViewId > fixedViewIds;

	/** Type of transformation model used to map the solved result back onto a reference view. */
	public enum MapbackModel { TRANSLATION, RIGID };

	public ArrayList< ViewId > mapBackViewIds;

	public Model<?> mapBackModel;

	@Option(names = { "-s", "--sourcePoints" }, required = true, description = "which source to use for the solve, IP (interest points) or STITCHING")
	protected SolverSource sourcePoints = null;


	@Option(names = { "--groupIllums" }, description = "group all illumination directions that belong to the same angle/channel/tile/timepoint together as one view, e.g. to stitch illums as one (default: false for IP, true for stitching)")
	protected Boolean groupIllums = null;

	@Option(names = { "--groupChannels" }, description = "group all channels that belong to the same angle/illumination/tile/timepoint together as one view, e.g. to stitch channels as one (default: false for IP, true for stitching)")
	protected Boolean groupChannels = null;

	@Option(names = { "--groupTiles" }, description = "group all tiles that belong to the same angle/channel/illumination/timepoint together as one view, e.g. to align across angles (default: false)")
	protected Boolean groupTiles = null;

	@Option(names = { "--splitTimepoints" }, description = "group all angles/channels/illums/tiles that belong to the same timepoint as one View, e.g. for stabilization across time (default: false)")
	protected Boolean splitTimepoints = null;


	@Option(names = { "-l", "--label" }, required = false, description = "label(s) of the interest points used for registration (e.g. -l beads -l nuclei)")
	protected ArrayList<String> labels = null;

	@Option(names = { "-lw", "--labelweights" }, required = false, description = "weights of label(s) of the interest points used for registration (e.g. -l 1.0 -l 0.1, default: 1.0)")
	protected ArrayList<Double> labelweights = null;


	@Option(names = { "--method" }, description = "global optimization method; ONE_ROUND_SIMPLE, ONE_ROUND_ITERATIVE, TWO_ROUND_SIMPLE or TWO_ROUND_ITERATIVE. Two round handles unconnected tiles, iterative handles wrong links (default: ONE_ROUND_SIMPLE)")
	protected GlobalOptType globalOptType = GlobalOptType.ONE_ROUND_SIMPLE;

	@Option(names = { "-pa", "--preAlign" }, required = false, description = "whether to pre-align before solving (PREALIGN) or to initialize with the current transformations (NO_PREALIGN), (default: NO_PREALIGN)")
	protected PreAlign preAlign = PreAlign.NO_PREALIGN;

	@Option(names = { "--relativeThreshold" }, description = "relative error threshold for iterative solvers, how many times worse than the average error a link needs to be (default: 3.5)")
	protected double relativeThreshold = 3.5;

	@Option(names = { "--absoluteThreshold" }, description = "absoluted error threshold for iterative solver to drop a link in pixels (default: 7.0)")
	protected double absoluteThreshold = 7.0;

	@Option(names = { "--maxError" }, description = "max error for the solve (default: 5.0)")
	protected Double maxError = 5.0;

	@Option(names = { "--maxIterations" }, description = "max number of iterations for solve (default: 10,000)")
	protected Integer maxIterations = 10000;

	@Option(names = { "--maxPlateauwidth" }, description = "max plateau witdth for solve (default: 200)")
	protected Integer maxPlateauwidth = 200;

	@Option(names = { "--disableFixedViews" }, description = "disable fixing of views (see --fixedViews)")
	protected boolean disableFixedViews = false;

	@Option(names = { "-fv", "--fixedViews" }, description = "define a list of (or a single) fixed view ids (time point, view setup), e.g. -fv '0,0' -fv '0,1' (default: first view id)")
	protected String[] fixedViews = null;

	@Option(names = { "--enableMapbackViews" }, description = "enable mapping back of views (see --mapbackViews and --mapbackModel), requires --disableFixedViews.")
	protected boolean enableMapbackViews = false;

	@Option(names = { "--mapbackViews" }, description = "define a view id (time point, view setup) onto which the registration result is mapped back onto, it needs to be one per independent registration subset (e.g. timepoint) (only works if no views are fixed), e.g. --mapbackViews '0,0' (default: first view id)")
	protected String[] mapbackViews = null;

	@Option(names = { "--mapbackModel" }, description = "which transformation model to use for mapback if it is activated; TRANSLATION or RIGID (default: RIGID)")
	protected MapbackModel mapbackModelEntry = MapbackModel.RIGID;

	@Override
	public Void call() throws Exception
	{
		this.setRegion();
		initRegistrationParameters();

		if ( !this.setupParameters( dataGlobal ) )
			return null;

		final HashMap< ViewId, HashMap< String, Double > > labelMapGlobal;

		// setup specific things for Interestpoints or Stitching as a source
		if ( sourcePoints == SolverSource.IP )
		{
			if ( labels == null || labels.size() == 0 )
			{
				System.out.println( "No labels specified. Stopping." );
				return null;
			}

			if ( labelweights == null || labelweights.size() == 0 )
			{
				labelweights = new ArrayList<>();
				labels.forEach( label -> labelweights.add( 1.0 ));
			}

			if ( labelweights.size() != labels.size() )
			{
				System.out.println( "You need to specify as many weights as labels, or do not specify weights at all" );
				return null;
			}

			final HashMap< String, Double > map = new HashMap<>();

			for ( int i = 0; i < labels.size(); ++i )
				map.put( labels.get( i ), labelweights.get( i ) ); // weights are used for the solve

			System.out.println( "labels & weights: " + map);

			labelMapGlobal = SparkGeometricDescriptorMatching.buildLabelMap( dataGlobal, viewIdsGlobal, map );

			if ( groupIllums == null )
				groupIllums = false;

			if ( groupChannels == null )
				groupChannels = false;

			if ( groupTiles == null )
				groupTiles = false;

			if ( splitTimepoints == null )
				splitTimepoints = false;
		}
		else
		{
			System.out.println( "Using stitching results as source for solve." );

			labelMapGlobal = null;

			if ( groupIllums == null )
				groupIllums = true;

			if ( groupChannels == null )
				groupChannels = true;

			if ( groupTiles == null )
				groupTiles = false;

			if ( splitTimepoints == null )
				splitTimepoints = false;
		}

		System.out.println("The following grouping/splitting modes are set: ");
		System.out.println("groupIllums: " + groupIllums);
		System.out.println("groupChannels: " + groupChannels);
		System.out.println("groupTiles: " + groupTiles);
		System.out.println("splitTimepoints: " + splitTimepoints);

		System.out.println("Other parameters: ");
		System.out.println("transformationModel: " + transformationModel );
		System.out.println("regularizationModel: " + regularizationModel + ( regularizationModel == RegularizationModel.NONE ? "" : " (lambda=" + regularizationLambda + ")" ) );
		System.out.println("method: " + globalOptType );
		System.out.println("preAlign: " + preAlign );
		System.out.println("sourcePoints: " + sourcePoints );
		System.out.println("relativeThreshold: " + relativeThreshold );
		System.out.println("absoluteThreshold: " + absoluteThreshold );
		System.out.println("maxError: " + maxError );
		System.out.println("maxIterations: " + maxIterations );
		System.out.println("maxPlateauwidth: " + maxPlateauwidth );
		System.out.println("disableFixedViews: " + disableFixedViews );
		System.out.println("fixedViews: " + ( fixedViews == null ? "null" : Arrays.toString( fixedViews ) ) );
		System.out.println("labels: " + ( labels == null ? "null" : Arrays.toString( labels.toArray() ) ));
		System.out.println("labelweights: " + ( labelweights == null ? "null" : Arrays.toString( labelweights.toArray() ) ));

		// identify subsets exactly like the GUI (strategy + bounding-box overlap + connected components)
		final PairwiseSetup< ViewId > setup = setupGroups( viewReg, AdvancedRegistrationParameters.getGroups( dataGlobal, viewIdsGlobal, groupTiles, groupIllums, groupChannels, splitTimepoints ) );
		final ArrayList< Subset< ViewId > > subsets = setup.getSubsets();

		// assemble fixed views (GUI: strategy defaults + first view per subset / user list / nothing)
		final HashSet< ViewId > fixedViewIds = new HashSet<>( setup.getDefaultFixedViews() );

		if ( !this.disableFixedViews )
		{
			if ( this.fixedViewIds == null || this.fixedViewIds.size() == 0 )
				fixedViewIds.addAll( assembleFixed( subsets ) );
			else
				fixedViewIds.addAll( this.fixedViewIds );
		}

		System.out.println("The following ViewIds are used as fixed views: ");
		fixedViewIds.forEach( vid -> System.out.print( Group.pvid( vid ) + ", ") );
		System.out.println();

		// run global optimization
		final Collection< Group< ViewId > > groups;

		if ( !groupTiles && !groupIllums && !groupChannels && !splitTimepoints )
			groups = new ArrayList<>();
		else // for grouping all we need here is the set of groups
			groups = setup.getGroups();

		// parse view setup ID comparison pairs from file (null = all-to-all)
		final HashSet< Pair< Integer, Integer > > vsComparisonPairs = parseVsComparisonsFile( vsComparisonsFile );

		final PointMatchCreator pmc;

		if ( sourcePoints == SolverSource.IP )
			pmc = setupPointMatchesFromInterestPoints(dataGlobal, viewIdsGlobal, labelMapGlobal, groups, fixedViewIds, vsComparisonPairs );
		else
			pmc = setupPointMatchesStitching(dataGlobal, viewIdsGlobal, vsComparisonPairs);

		if ( pmc == null )
		{
			System.out.println( "No views are connected, stopping." );
			return null;
		}

		final GlobalOptimizationParameters globalOptParameters = new GlobalOptimizationParameters(relativeThreshold, absoluteThreshold, globalOptType, preAlign == PreAlign.PREALIGN, false );
		final Collection< Pair< Group< ViewId >, Group< ViewId > > > removedInconsistentPairs = new ArrayList<>();
		final HashMap<ViewId, Tile > models;
		final Model<?> model = createModelInstance(transformationModel, regularizationModel, regularizationLambda);

		if ( globalOptParameters.method == GlobalOptType.ONE_ROUND_SIMPLE )
		{
			final ConvergenceStrategy cs = new ConvergenceStrategy( maxError, maxIterations, maxPlateauwidth );

			models = (HashMap)GlobalOpt.computeTiles(
							(Model)(Object)model,
							globalOptParameters.preAlign,
							pmc,
							cs,
							fixedViewIds,
							groups,
							false );
		}
		else if ( globalOptParameters.method == GlobalOptType.ONE_ROUND_ITERATIVE )
		{
			models = (HashMap)GlobalOptIterative.computeTiles(
							(Model)(Object)model,
							globalOptParameters.preAlign,
							pmc,
							new SimpleIterativeConvergenceStrategy( Double.MAX_VALUE, maxIterations, maxPlateauwidth, globalOptParameters.relativeThreshold, globalOptParameters.absoluteThreshold ),
							new MaxErrorLinkRemoval(),
							removedInconsistentPairs,
							fixedViewIds,
							groups,
							false );
		}
		else //if ( globalOptParameters.method == GlobalOptType.TWO_ROUND_SIMPLE || globalOptParameters.method == GlobalOptType.TWO_ROUND_ITERATIVE )
		{
			if ( globalOptParameters.method == GlobalOptType.TWO_ROUND_SIMPLE )
				globalOptParameters.relativeThreshold = globalOptParameters.absoluteThreshold  = Double.MAX_VALUE;

			models = (HashMap)GlobalOptTwoRound.computeTiles(
					(Model & Affine3D)(Object)model,
					globalOptParameters.preAlign,
					pmc,
					new SimpleIterativeConvergenceStrategy( Double.MAX_VALUE, maxIterations, maxPlateauwidth, globalOptParameters.relativeThreshold, globalOptParameters.absoluteThreshold ), // if it's simple, both will be Double.MAX
					new MaxErrorLinkRemoval(),
					removedInconsistentPairs,
					new MetaDataWeakLinkFactory(
							dataGlobal.getViewRegistrations().getViewRegistrations(),
							new SimpleBoundingBoxOverlap<>(
									dataGlobal.getSequenceDescription().getViewSetups(),
									dataGlobal.getViewRegistrations().getViewRegistrations() ) ),
					new ConvergenceStrategy( Double.MAX_VALUE ),
					fixedViewIds,
					groups,
					true );
		}

		// update models in ViewRegistration
		if ( models == null || models.keySet().size() == 0 )
		{
			System.out.println( "No transformations could be found, stopping." );
			return null;
		}

		SimpleMultiThreading.threadWait( 100 );

		System.out.println( "\nFinal models: " + models.size() );

		// mapback (same as GUI: one model per registration subset, computed from the reference view's
		// registration BEFORE the new transform is stored and its solved model), then pre-concatenated to all views
		final HashMap< ViewId, AffineTransform3D > mapBackPerView = new HashMap<>();

		if ( enableMapbackViews )
		{
			final HashMap< ViewId, ViewId > mapBackViewFor = assembleMapBack( subsets, this.mapBackViewIds );
			final HashMap< ViewId, AffineTransform3D > mapBackPerRef = new HashMap<>();

			for ( final ViewId ref : new HashSet<>( mapBackViewFor.values() ) )
			{
				final Tile< ? > refTile = models.get( ref );

				if ( refTile == null )
				{
					System.out.println( "WARNING: mapback view " + Group.pvid( ref ) + " has no model (not connected), views of this subset are NOT mapped back." );
					continue;
				}

				// from the corners of the extent of the reference view: its image box, for a sheared view the first
				// plane of its raw stack where the image loader places it, never the corners of its canvas
				final AffineTransform3D mapBack = TransformationTools.computeMapBackModel(
						ViewExtent.of( dataGlobal.getSequenceDescription().getViewDescription( ref ).getViewSetup() ),
						dataGlobal.getViewRegistrations().getViewRegistration( ref ).getModel(),
						(AbstractModel< ? >)refTile.getModel(),
						mapBackModel.copy() );

				System.out.println( "Mapback model (" + mapBackModel.getClass().getSimpleName() + ", pre-concatenated to all views of this subset) for " + Group.pvid( ref ) + ": " + mapBack );

				if ( mapBack != null )
					mapBackPerRef.put( ref, mapBack );
			}

			mapBackViewFor.forEach( ( viewId, ref ) -> mapBackPerView.put( viewId, mapBackPerRef.get( ref ) ) );
		}

		for ( final ViewId viewId : viewIdsGlobal )
		{
			final Tile< ? extends AbstractModel< ? > > tile = models.get( viewId );
			final ViewRegistration vr = dataGlobal.getViewRegistrations().getViewRegistration( viewId );
			TransformationTools.storeTransformation( vr, viewId, tile, mapBackPerView.get( viewId ), model.getClass().getSimpleName() );
		}

		// print per-view transformations + identity-vs-non-identity summary,
		// gated by TransformationTools.maxPerViewTransformLog
		if ( mapBackPerView.isEmpty() )
		{
			TransformationTools.printAndSummarizeTransformations( viewIdsGlobal, models );
		}
		else
		{
			// print what is actually stored: mapback composed with the solved model
			System.out.println( "Final transformation models (mapback model pre-concatenated):" );
			final HashMap< ViewId, Tile< ? > > stored = new HashMap<>();

			for ( final ViewId viewId : viewIdsGlobal )
			{
				final Tile< ? > tile = models.get( viewId );
				final AffineTransform3D t = tile == null ? new AffineTransform3D() : TransformationTools.getAffineTransform( (Affine3D< ? >)tile.getModel() );
				final AffineTransform3D mapBack = mapBackPerView.get( viewId );

				if ( mapBack != null )
					t.preConcatenate( mapBack );

				stored.put( viewId, new Tile<>( TransformationTools.getModel( t ) ) );
			}

			TransformationTools.printAndSummarizeTransformations( viewIdsGlobal, stored );
		}

		
		// get all timepoints
		//final List< TimePoint > timepointToProcess = SpimData2.getAllTimePointsSorted( dataGlobal, viewIdsGlobal );

		/*
		// identify groups/subsets
		final Set< Group< ViewId > > groups = arp.getGroups( dataGlobal, viewIdsGlobal, groupTiles, groupIllums, groupChannels );
		final PairwiseSetup< ViewId > setup = arp.pairwiseSetupInstance( this.registrationTP, viewIdsGlobal, groups );
		final OverlapDetection<ViewId> overlapDetection = GeometricDescriptorSpark.getOverlapDetection( dataGlobal, this.viewReg );
		GeometricDescriptorSpark.identifySubsets( setup, overlapDetection );


		// get the grouping parameters
		final GroupParameters gp = new GroupParameters();
		gp.grouping = InterestpointGroupingType.DO_NOT_GROUP;
		*/

		if (!dryRun)
		{
			System.out.println( "Saving resulting XML ... ");
			new XmlIoSpimData2().save( dataGlobal, xmlURI );
		}

		System.out.println( "Done.");
		return null;
	}

	/**
	 * Builds the point-match creator for a solve from the pairwise stitching results stored in the dataset.
	 * Only results between selected views are used, i.e. all views of both groups of a result must be in
	 * {@code viewIdsGlobal}. If {@code vsComparisonPairs} is given, only results whose two view setup IDs
	 * form an allowed pair are kept. Results whose stored hash does not match the current
	 * {@link ViewRegistration}s of the two views (i.e. the views were transformed after stitching) are
	 * dropped with an explanatory message. Selected views without any remaining result are reported and
	 * still take part in the solve (without links), so that the two-round methods can place them using
	 * the metadata weak links, like {@link #setupPointMatchesFromInterestPoints} does for interest points.
	 *
	 * @param dataGlobal the dataset holding the stitching results and view registrations
	 * @param viewIdsGlobal the views being solved; results involving any other view are ignored
	 * @param vsComparisonPairs allowed pairs of view setup IDs as {@code (min, max)}, or {@code null} to
	 *             allow all pairs
	 * @return a creator over the remaining stitching results (plus the unconnected selected views), or
	 *         {@code null} if no link remains
	 */
	public static PointMatchCreator setupPointMatchesStitching(
			final SpimData2 dataGlobal,
			final ArrayList< ViewId > viewIdsGlobal,
			final HashSet< Pair< Integer, Integer > > vsComparisonPairs )
	{
		Collection< PairwiseStitchingResult< ViewId > > results = dataGlobal.getStitchingResults().getPairwiseResults().values();

		// only process links between selected views (as the GUI does), i.e. drop every result in which
		// one of the two groups contains a view that is not part of this solve
		final HashSet< ViewId > selectedViews = new HashSet<>( viewIdsGlobal );
		final int numAll = results.size();
		results = results.stream().filter( psr ->
				selectedViews.containsAll( psr.pair().getA().getViews() ) && selectedViews.containsAll( psr.pair().getB().getViews() ) )
			.collect( Collectors.toList() );
		System.out.println( "Selected views filter: kept " + results.size() + " of " + numAll + " stitching pairs." );

		if ( vsComparisonPairs != null )
		{
			final int before = results.size();
			results = results.stream().filter( psr ->
			{
				final int vsA = psr.pair().getA().getViews().iterator().next().getViewSetupId();
				final int vsB = psr.pair().getB().getViews().iterator().next().getViewSetupId();
				return vsComparisonPairs.contains( new ValuePair<>( Math.min(vsA,vsB), Math.max(vsA,vsB) ) );
			}).collect( Collectors.toList() );
			System.out.println( "vsComparisons filter: kept " + results.size() + " of " + before + " stitching pairs." );
		}

		// filter bad hashes here
		final int numLinksBefore = results.size();
		results = results.stream().filter( psr -> 
		{
			final ViewId firstVidA = psr.pair().getA().getViews().iterator().next();
			final ViewId firstVidB = psr.pair().getB().getViews().iterator().next();
			final ViewRegistration vrA = dataGlobal.getViewRegistrations().getViewRegistration( firstVidA );
			final ViewRegistration vrB = dataGlobal.getViewRegistrations().getViewRegistration( firstVidB );
			final double hash = PairwiseStitchingResult.calculateHash( vrA, vrB );
			return psr.getHash() == hash;
		}).collect( Collectors.toList() );
		final int numLinksAfter = results.size();

		if (numLinksAfter != numLinksBefore)
		{
			System.out.println("Removed " + ( numLinksBefore - numLinksAfter ) + " of " + numLinksBefore + 
					" pairwise results because the underlying view registrations have changed.");
			System.out.println("Did you try to re-run the global optimization after aligning the dataset?");
			System.out.println("In that case, you can remove the latest transformation and try again.");
		}

		if (numLinksAfter < 1)
		{
			System.out.println( new Date(System.currentTimeMillis()) + ": no links remaining, stopping.");
			return null;
		}

		final ImageCorrelationPointMatchCreator pmc = new ImageCorrelationPointMatchCreator( results );

		// ImageCorrelationPointMatchCreator only knows the views of its results, so a selected view without
		// any (remaining) stitching result would get no tile in the global optimization: one-round methods
		// store identity for it anyway, but the two-round methods could not place it using the metadata weak
		// links either. Add such views to the set of views (without links), as the interest point path does.
		final HashSet< ViewId > connectedViews = pmc.getAllViews();
		final List< ViewId > unconnectedViews =
				viewIdsGlobal.stream().filter( v -> !connectedViews.contains( v ) ).sorted().collect( Collectors.toList() );

		System.out.println( "Total number of pairs of views that are connected: " + results.size() );
		System.out.println( "Total number of views: " + viewIdsGlobal.size() );
		System.out.println( "Total number of connected views: " + connectedViews.size() + " (" + unconnectedViews.size() + " missing that are not connected)");

		if ( unconnectedViews.isEmpty() )
			return pmc;

		System.out.println( "The following views have no stitching result and are added to the global optimization without links:" );
		unconnectedViews.forEach( v -> System.out.println( "\t" + Group.pvid( v ) ) );

		final HashSet< ViewId > allViews = new HashSet<>( connectedViews );
		allViews.addAll( unconnectedViews );

		return new PointMatchCreator()
		{
			@Override
			public HashSet< ViewId > getAllViews()
			{
				return new HashSet<>( allViews ); // GlobalOpt modifies the returned set
			}

			@Override
			public < M extends Model< M > > void assignWeights(
					final HashMap< ViewId, Tile< M > > tileMap,
					final ArrayList< Group< ViewId > > groups,
					final Collection< ViewId > fixedViews )
			{
				pmc.assignWeights( tileMap, groups, fixedViews );
			}

			@Override
			public < M extends Model< M > > void assignPointMatches(
					final HashMap< ViewId, Tile< M > > tileMap,
					final ArrayList< Group< ViewId > > groups,
					final Collection< ViewId > fixedViews )
			{
				pmc.assignPointMatches( tileMap, groups, fixedViews );
			}
		};
	}

	/** the list of a (view, label) */
	private static InterestPoints interestPointList( final SpimData2 data, final ViewId viewId, final String label )
	{
		return data.getViewInterestPoints().getViewInterestPointLists( viewId ).getInterestPointList( label );
	}

	/**
	 * Builds the point-match creator for a solve from the stored corresponding interest points. The interest
	 * points of the requested views and labels are loaded once, in parallel, and shared by all pairs. The pairs
	 * come from the stored correspondences themselves: the partners of every (view, label), which the interest
	 * point store answers from its index without loading points (Lila Schweinfurth, branch ip-store-update),
	 * restricted to the selected views and labels and optionally by {@code vsComparisonPairs}. For every pair
	 * and every combination of their labels, the correspondences of view A that point to view B (read for that
	 * partner only) are turned into point matches whose coordinates are transformed into global space with the
	 * views' current registration models, and added as inliers of a {@link PairwiseResult} that carries both
	 * labels (used to assign the label weights). Pairs in which both views are fixed, or both belong to the same
	 * group, are skipped. Views without any connection are added as a self-pair without inliers so that they
	 * still take part in the solve. If loading fails with an {@link InterruptedException} or
	 * {@link ExecutionException}, the stack trace is printed and the JVM exits with status 1.
	 *
	 * @param dataGlobal the dataset holding interest points, correspondences and view registrations
	 * @param viewIdsGlobal the views to connect
	 * @param labelMap for every view, the interest point labels to use mapped to their weights
	 * @param groups groups of views that are treated as one view; pairs within a group are not connected
	 * @param fixedViewIds views held fixed during the solve; pairs of two fixed views are not connected
	 * @param vsComparisonPairs allowed pairs of view setup IDs as {@code (min, max)}, or {@code null} to
	 *             allow all pairs
	 * @return a creator over all connected pairs (plus the unconnected views), or {@code null} if no pair
	 *         at all was found
	 */
	public static InterestPointMatchCreator setupPointMatchesFromInterestPoints(
			final SpimData2 dataGlobal,
			final ArrayList< ViewId > viewIdsGlobal,
			final Map< ViewId, ? extends Map< String, Double > > labelMap,
			final Collection< Group< ViewId > > groups,
			final HashSet< ViewId > fixedViewIds,
			final HashSet< Pair< Integer, Integer > > vsComparisonPairs )
	{
		// load all interest points and correspondences
		System.out.println( "Loading all relevant interest points (in parallel) ... ");

		final ArrayList< Pair< ViewId, String > > ipsToLoad = new ArrayList<>();
		viewIdsGlobal.forEach( viewId -> labelMap.get( viewId ).forEach( (label, weight) -> ipsToLoad.add( new ValuePair<>( viewId, label ) ) ));

		final List< Pair< Pair< ViewId, ViewId >, PairwiseResult< ? > > > pairs = Collections.synchronizedList( new ArrayList<>() );
		final Set< ViewId > connectedViews = Collections.synchronizedSet( new HashSet<>() );
		// interest points per (view, label), shared by all pairs
		final Map< Pair< ViewId, String >, Map< Integer, InterestPoint > > pointMaps = new ConcurrentHashMap<>();

		final ForkJoinPool pool = new ForkJoinPool( Math.max( 32, Runtime.getRuntime().availableProcessors() ) );

		try
		{
			final AtomicInteger progress = new AtomicInteger( 0 );

			pool.submit( () -> ipsToLoad.parallelStream().forEach( info ->
			{
				pointMaps.put( info, interestPointList( dataGlobal, info.getA(), info.getB() ).getInterestPointsCopy() );

				ViewUtil.progressPercentage(progress.incrementAndGet(), ipsToLoad.size() );
			})).get();

			// extract all corresponding interest points for given ViewId's and label
			System.out.println( "\nSetting up all corresponding interest points (in parallel) ... ");

			// only view pairs that share correspondences, ordered as in viewIdsGlobal (vA before vB)
			final Map< ViewId, Integer > viewIndex = new HashMap<>();
			for ( int i = 0; i < viewIdsGlobal.size(); ++i )
				viewIndex.put( viewIdsGlobal.get( i ), i );

			final Set< Pair< ViewId, ViewId > > connectedPairs = Collections.synchronizedSet( new HashSet<>() );
			pool.submit( () -> viewIdsGlobal.parallelStream().forEach( vA ->
			{
				for ( final String labelA : labelMap.get( vA ).keySet() )
				{
					for ( final Pair< ViewId, String > partner : interestPointList( dataGlobal, vA, labelA ).getCorrespondingViews() )
					{
						final ViewId vB = partner.getA();
						final String labelB = partner.getB();

						if ( vB.equals( vA ) || !viewIndex.containsKey( vB ) )
							continue;

						if ( !labelMap.get( vB ).containsKey( labelB ) )
							continue;

						if ( vsComparisonPairs != null )
						{
							final int setupA = vA.getViewSetupId();
							final int setupB = vB.getViewSetupId();
							final Pair< Integer, Integer > setupPair = new ValuePair<>( Math.min( setupA, setupB ), Math.max( setupA, setupB ) );
							if ( !vsComparisonPairs.contains( setupPair ) )
								continue;
						}

						if ( viewIndex.get( vA ) < viewIndex.get( vB ) )
							connectedPairs.add( new ValuePair<>( vA, vB ) );
						else
							connectedPairs.add( new ValuePair<>( vB, vA ) );
					}
				}
			})).get();

			final ArrayList< Pair< ViewId, ViewId > > tasks = new ArrayList<>( connectedPairs );
			tasks.sort( ( first, second ) ->
			{
				final int compareA = Integer.compare( viewIndex.get( first.getA() ), viewIndex.get( second.getA() ) );
				if ( compareA != 0 )
					return compareA;
				return Integer.compare( viewIndex.get( first.getB() ), viewIndex.get( second.getB() ) );
			} );
			System.out.println( "Views pairs with correspondences: " + tasks.size() );

			progress.set( 0 );

			// ViewRegistration.updateModel() rebuilds the shared model in place and getModel() returns that
			// live object; calling them from the parallel loop below lets one thread read a half-built model
			// (e.g. missing the calibration), which silently corrupts point coordinates by tens of thousands
			// of pixels. Compute every model once, sequentially, and hand out private copies.
			final Map< ViewId, AffineTransform3D > models = new HashMap<>();
			for ( final ViewId viewId : viewIdsGlobal )
			{
				final ViewRegistration vr = dataGlobal.getViewRegistrations().getViewRegistration( viewId );
				vr.updateModel();
				models.put( viewId, vr.getModel().copy() );
			}

			pool.submit( () -> tasks.parallelStream().forEach( pair ->
			{
				progress.incrementAndGet();

				final ViewId vA = pair.getA();
				final ViewId vB = pair.getB();

				// both are fixed, no need to connect them
				if ( fixedViewIds.contains( vA ) && fixedViewIds.contains( vB ) )
				{
					System.out.println( "Not assigning " + Group.pvid( vA ) + " <> " + Group.pvid( vB ) + " because they are both fixed." );
					return;
				}

				// both are part of the same group, no need to connect them
				for ( final Group< ViewId > group : groups )
					if ( group.contains( vA ) && group.contains( vB ) )
					{
						System.out.println( "Not assigning " + Group.pvid( vA ) + " <> " + Group.pvid( vB ) + " because they are part of the same group." );
						return;
					}

				final AffineTransform3D mA = models.get( vA );
				final AffineTransform3D mB = models.get( vB );

				// iterate over all pairs of labels
				for ( final String labelA : labelMap.get( vA ).keySet() )
					for ( final String labelB : labelMap.get( vB ).keySet() )
					{
						final PairwiseResult< InterestPoint > pairResult = new PairwiseResult<>( false );
						final ArrayList<PointMatchGeneric<InterestPoint>> inliers = new ArrayList<>();
		
						// set labels (required by InterestPointMatchCreator to assign weights)
						pairResult.setLabelA( labelA );
						pairResult.setLabelB( labelB );
		
						// only the correspondences from (vA, labelA) to (vB, labelB)
						final Collection<CorrespondingInterestPoints> cpA =
								interestPointList( dataGlobal, vA, labelA ).getCorrespondingInterestPointsCopy( vB, labelB );
						if ( cpA.isEmpty() )
							continue;

						final Map< Integer, InterestPoint> ipListA = pointMaps.computeIfAbsent(
								new ValuePair<>( vA, labelA ),
								key -> interestPointList( dataGlobal, vA, labelA ).getInterestPointsCopy() );
						final Map< Integer, InterestPoint> ipListB = pointMaps.computeIfAbsent(
								new ValuePair<>( vB, labelB ),
								key -> interestPointList( dataGlobal, vB, labelB ).getInterestPointsCopy() );
		
						for ( final CorrespondingInterestPoints p : cpA )
						{
							if ( p.getCorrespodingLabel().equals( labelB ) && p.getCorrespondingViewId().equals( vB ) )
							{
								InterestPoint ipA = ipListA.get( p.getDetectionId() ); // now that it is a hashmap and not a list, it is no bug anymore
								InterestPoint ipB = ipListB.get( p.getCorrespondingDetectionId() ); // now that it is a hashmap and not a list, it is no bug anymore
		
								// transform into fresh arrays and create new points instead of modifying ipA/ipB:
								// the correspondences are not bijective (one point may correspond to several in the
								// other view), so the same InterestPoint can show up in several matches of this pair
								// and would otherwise get the model applied more than once
								final double[] lA = new double[ 3 ], lB = new double[ 3 ];
								mA.apply( ipA.getL(), lA );
								mB.apply( ipB.getL(), lB );

								inliers.add( new PointMatchGeneric<>( new InterestPoint( ipA.getId(), lA ), new InterestPoint( ipB.getId(), lB ) ) );
							}
						}
		
						// set inliers
						if ( inliers.size() > 0 )
						{
							System.out.println( Group.pvid( vA ) + " <-> " + Group.pvid( vB ) + ": " + inliers.size() + " correspondences added." );
							pairResult.setInliers( inliers, 0.0 );
							pairs.add( new ValuePair<>( new ValuePair<>( vA, vB ), pairResult)) ;
							connectedViews.add( vA );
							connectedViews.add( vB );
						}
					}

				ViewUtil.progressPercentage(progress.get(), tasks.size() );
			})).get();
		} catch (InterruptedException | ExecutionException e)
		{
			e.printStackTrace();
			System.exit( 1 );
		}

		pool.shutdown();

		final int missing = viewIdsGlobal.size() - connectedViews.size();

		System.out.println( "Total number of pairs of views that are connected: " + pairs.size() );
		System.out.println( "Total number of views: " + viewIdsGlobal.size() );
		System.out.println( "Total number of connected views: " + connectedViews.size() + " (" + missing + " missing that are not connected)");

		// add all ViewIds that are not connected
		if ( missing > 0 )
			for ( final ViewId viewId : viewIdsGlobal )
				if ( !connectedViews.contains( viewId ) )
				{
					final PairwiseResult< InterestPoint > pairResult = new PairwiseResult<>( false );

					final String randomLabel = labelMap.get( viewId ).keySet().iterator().next();

					pairResult.setLabelA( randomLabel );
					pairResult.setLabelB( randomLabel );

					pairResult.setInliers( new ArrayList<>(), 0.0 );
					pairs.add( new ValuePair<>( new ValuePair<>( viewId, viewId ), pairResult)) ; // we are connecting it to itself with no inliers so it is in the list
				}

		if ( pairs.size() > 0 )
			return new InterestPointMatchCreator( pairs, labelMap );
		else
			return null;
	}

	/**
	 * GUI "Fix first view": the first (sorted) view of every subset.
	 *
	 * @param subsets the independent registration subsets; empty subsets are skipped
	 * @return the first view of every non-empty subset
	 */
	public static HashSet< ViewId > assembleFixed( final List< Subset< ViewId > > subsets )
	{
		final HashSet< ViewId > fixed = new HashSet<>();

		for ( final Subset< ViewId > subset : subsets )
			if ( subset.getViews().size() > 0 )
				fixed.add( Subset.getViewsSorted( subset.getViews() ).get( 0 ) );

		return fixed;
	}

	/**
	 * GUI "Map back to first/user defined view": one reference view per subset. For each subset the first
	 * view of {@code mapBackViewIds} that it contains is used; if there is none, the first (sorted) view of
	 * the subset. The chosen reference views are printed.
	 *
	 * @param subsets the independent registration subsets; empty subsets are skipped
	 * @param mapBackViewIds user-defined reference views, or {@code null} to use the first view of every
	 *             subset
	 * @return for every view the mapback (reference) view of its subset
	 */
	public static HashMap< ViewId, ViewId > assembleMapBack(
			final List< Subset< ViewId > > subsets,
			final ArrayList< ViewId > mapBackViewIds )
	{
		final HashMap< ViewId, ViewId > map = new HashMap<>();

		for ( final Subset< ViewId > subset : subsets )
		{
			if ( subset.getViews().size() == 0 )
				continue;

			// user-specified view in this subset, otherwise the first one
			ViewId mapBackView = Subset.getViewsSorted( subset.getViews() ).get( 0 );

			if ( mapBackViewIds != null )
				for ( final ViewId mbv : mapBackViewIds )
					if ( subset.contains( mbv ) )
					{
						mapBackView = mbv;
						break;
					}

			for ( final ViewId viewId : subset.getViews() )
				map.put( viewId, mapBackView );
		}

		System.out.println("The following ViewIds are used for mapback: ");
		new HashSet<>( map.values() ).forEach( vid -> System.out.print( Group.pvid( vid ) + ", ") );
		System.out.println();

		return map;
	}

	/**
	 * Validates the fixed-view and mapback options and resolves them against the dataset. With
	 * {@code --disableFixedViews}, {@link #fixedViewIds} is set to {@code null}; if
	 * {@code --enableMapbackViews} is also set, {@code --mapbackViews} is parsed into {@link #mapBackViewIds}
	 * ({@code null} if not given, meaning the first view of every subset) and {@link #mapBackModel} is
	 * instantiated according to {@code --mapbackModel}. Otherwise {@code --fixedViews} is parsed into
	 * {@link #fixedViewIds} ({@code null} if not given). View IDs that do not exist in the dataset are
	 * dropped with a warning.
	 *
	 * @param dataGlobal the dataset against which the given view IDs are validated
	 * @return always {@code true}
	 * @throws IllegalArgumentException if {@code --enableMapbackViews} is used without
	 *             {@code --disableFixedViews} or together with {@code -rtp TO_REFERENCE_TIMEPOINT}, or if
	 *             none of the given fixed or mapback views exists in the dataset
	 */
	public boolean setupParameters( final SpimData2 dataGlobal )
	{
		if ( !disableFixedViews && enableMapbackViews )
			throw new IllegalArgumentException("You cannot use '--enableMapbackViews' without '--disableFixedViews'.");

		if ( enableMapbackViews && registrationTP == RegistrationType.TO_REFERENCE_TIMEPOINT )
			throw new IllegalArgumentException("'--enableMapbackViews' is not supported with '-rtp TO_REFERENCE_TIMEPOINT' (the GUI does not map back in this mode either).");

		// fixed views and mapping back to original view
		if ( disableFixedViews )
		{
			if ( enableMapbackViews )
			{
				if ( mapbackViews == null || mapbackViews.length == 0 )
				{
					System.out.println( "First ViewId(s) will be used as mapback view for each respective registration subset (e.g. timepoint) ... ");

					this.mapBackViewIds = null;
				}
				else
				{
					// load mapback view
					System.out.println( "Parsing mapback ViewIds ... ");
	
					final ArrayList<ViewId> parsedViews = Import.getViewIds( mapbackViews ); // all views
					this.mapBackViewIds = Import.getViewIds( dataGlobal, parsedViews );

					if ( parsedViews.size() != mapBackViewIds.size() )
						System.out.println( "Warning: only " + mapBackViewIds.size() + " of " + parsedViews.size() + " that you specified for mapback views exist and are present.");

					if ( this.mapBackViewIds == null || this.mapBackViewIds.size() == 0 )
						throw new IllegalArgumentException( "Mapback views couldn't be parsed. Please provide valid mapback views." );
				}

				// load mapback model
				this.mapBackModel = (mapbackModelEntry == MapbackModel.TRANSLATION) ? new TranslationModel3D() : new RigidModel3D();

				System.out.println( "Mapback model=" + mapBackModel.getClass().getSimpleName() );
			}
			else
			{
				System.out.println( "No views are fixed and no mapping back is selected, i.e. the Views will more or less float in space (might be fine if desired)." );

				this.mapBackViewIds = null;
			}

			this.fixedViewIds = null;
		}
		else
		{
			// set/load fixed views
			if ( fixedViews == null || fixedViews.length == 0 )
			{
				System.out.println( "First ViewId(s) will be used as fixed for each respective registration subset (e.g. timepoint) ... ");

				this.fixedViewIds = null;
			}
			else
			{
				System.out.println( "Parsing fixed ViewIds ... ");

				final ArrayList<ViewId> parsedViews = Import.getViewIds( fixedViews ); // all views
				this.fixedViewIds = Import.getViewIds( dataGlobal, parsedViews );

				if ( parsedViews.size() != fixedViewIds.size() )
					System.out.println( "Warning: only " + fixedViewIds.size() + " of " + parsedViews.size() + " that you specified as fixed views exist and are present.");

				if ( this.fixedViewIds == null || this.fixedViewIds.size() == 0 )
					throw new IllegalArgumentException( "Fixed views couldn't be parsed. Please provide a valid fixed view." );

				System.out.println("The following ViewIds are fixed: ");
				fixedViewIds.forEach( vid -> System.out.print( Group.pvid( vid ) + ", ") );
				System.out.println();
			}

		}

		return true;
	}

	public static void main(final String... args)
	{
		System.out.println(Arrays.toString(args));
		System.exit(new CommandLine(new Solver()).execute(args));
	}

}

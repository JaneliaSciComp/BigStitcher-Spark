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
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

import mpicbg.spim.data.generic.base.Entity;
import mpicbg.spim.data.registration.ViewRegistrations;
import mpicbg.spim.data.sequence.Angle;
import mpicbg.spim.data.sequence.Channel;
import mpicbg.spim.data.sequence.Illumination;
import mpicbg.spim.data.sequence.Tile;
import mpicbg.spim.data.sequence.TimePoint;
import mpicbg.spim.data.sequence.ViewDescription;
import mpicbg.spim.data.sequence.ViewId;
import net.imglib2.RealInterval;
import net.imglib2.realtransform.AffineGet;
import net.imglib2.realtransform.AffineTransform3D;
import net.imglib2.util.Pair;
import net.imglib2.util.Util;
import net.imglib2.util.ValuePair;
import net.preibisch.bigstitcher.spark.abstractcmdline.AbstractRegistration;
import net.preibisch.bigstitcher.spark.abstractcmdline.AbstractSelectableViews;
import net.preibisch.bigstitcher.spark.util.Spark;
import net.preibisch.bigstitcher.spark.util.Spark.SerializablePairwiseStitchingResult;
import net.preibisch.bigstitcher.spark.util.ViewUtil;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.fiji.spimdata.XmlIoSpimData2;
import net.preibisch.mvrecon.fiji.spimdata.stitchingresults.PairwiseStitchingResult;
import net.preibisch.mvrecon.process.interestpointregistration.pairwise.constellation.grouping.Group;
import net.preibisch.stitcher.algorithm.FilteredStitchingResults;
import net.preibisch.stitcher.algorithm.GroupedViewAggregator;
import net.preibisch.stitcher.algorithm.GroupedViewAggregator.ActionType;
import net.preibisch.stitcher.algorithm.PairwiseStitching;
import net.preibisch.stitcher.algorithm.PairwiseStitchingParameters;
import net.preibisch.stitcher.algorithm.SpimDataFilteringAndGrouping;
import net.preibisch.stitcher.algorithm.TransformTools;
import net.preibisch.stitcher.algorithm.globalopt.TransformationTools;
import picocli.CommandLine;
import picocli.CommandLine.Option;
import scala.Tuple2;

/**
 * Spark command-line tool for distributed pairwise stitching. The selected views are grouped by
 * channel and illumination and compared tile against tile within each timepoint and angle; for every
 * overlapping pair of groups one Spark task computes the phase-correlation shift at the given
 * downsampling ({@code --downsampling}), optionally with sub-pixel accuracy. The results are filtered
 * by correlation ({@code --minR}, {@code --maxR}) and by maximum shift, stored as the dataset's
 * pairwise stitching results and, unless this is a dry run, saved to the XML. Sheared (stage-scanned) views are
 * refused: the phase correlation of BigStitcher is not expected to work on them (their images are padded with
 * zeros and their pyramid levels are sheared against each other), they are aligned with interest points.
 */
public class SparkPairwiseStitching extends AbstractSelectableViews
{
	private static final long serialVersionUID = 2745578960909812636L;

	@Option(names = { "-ds", "--downsampling" }, required = false, description = "Define the downsampling at which the stitching should be performed, e.g. -ds 4,4,1 (default: 2,2,1)")
	private String downsampling = "2,2,1";

	@Option(names = { "-p", "--peaksToCheck" }, description = "number of peaks in phase correlation image to check with cross-correlation (default: 5)")
	protected int peaksToCheck = 5;

	@Option(names = { "--disableSubpixelResolution" }, description = "do not use subpixel-accurate pairwise stitching")
	protected boolean disableSubpixelResolution = false;

	@Option(names = { "--minR" }, description = "minimum required cross correlation between two images (default: 0.3)")
	protected double minR = 0.3;

	@Option(names = { "--maxR" }, description = "maximum cross correlation between two images for a pair to be valid; a typical example is that correlations of 1.0 should be omitted (default: 1.0 / nothing omitted)")
	protected double maxR = 1.0;

	@Option(names = { "--maxShiftX" }, description = "maximum shift in X (in pixels) between two images that is allowed during pairwise comparison (default: any)")
	protected Double maxShiftX = null;

	@Option(names = { "--maxShiftY" }, description = "maximum shift in Y (in pixels) between two images that is allowed during pairwise comparison (default: any)")
	protected Double maxShiftY = null;

	@Option(names = { "--maxShiftZ" }, description = "maximum shift in Z (in pixels) between two images that is allowed during pairwise comparison (default: any)")
	protected Double maxShiftZ = null;

	@Option(names = { "--maxShiftTotal" }, description = "maximum shift (in pixels) between two images (total distance) that is allowed during pairwise comparison (default: any)")
	protected Double maxShiftTotal = null;

	@Option(names = { "--channelCombine" }, description = "defines how images of different channels of the same Tile are combined in the stitching process, AVERAGE or PICK_BRIGHTEST (default: AVERAGE)")
	protected ActionType channelCombine = ActionType.AVERAGE;

	@Option(names = { "--vsComparisonsFile" }, description = "path to a text file listing allowed view setup ID pairs (one pair per line, comma-separated), e.g. '0,1\\n1,2\\n2,3' (default: all-to-all)")
	protected String vsComparisonsFile = null;

	@Option(names = { "--illumCombine" }, description = "defines how images of different illuminations of the same Tile are combined in the stitching process, AVERAGE or PICK_BRIGHTEST (default: PICK_BRIGHTEST)")
	protected ActionType illumCombine = ActionType.PICK_BRIGHTEST;

	@Override
	public Void call() throws Exception
	{
		this.setRegion();

		final SpimData2 dataGlobal = this.loadSpimData2();

		if ( dataGlobal == null )
			return null;

		final ArrayList< ViewId > viewIdsGlobal = this.loadViewIds( dataGlobal );

		if ( viewIdsGlobal == null || viewIdsGlobal.size() == 0 )
			return null;

		// sheared (stage-scanned) views: the phase correlation runs in BigStitcher, which does not know them
		final String refused = ViewUtil.shearedViewsNotSupported( dataGlobal, viewIdsGlobal, "Pairwise stitching (stitching)",
				"The phase correlation is not expected to work on sheared volumes. Please align sheared tiles with interest points (detect-interestpoints, match-interestpoints, solver), or select only views that are not sheared." );

		if ( refused != null )
			throw new IllegalArgumentException( refused );

		// views with masks: the phase correlation of BigStitcher does not know masks either, it uses all pixels
		final String masksNotUsed = ViewUtil.masksNotUsed( dataGlobal, viewIdsGlobal, "Pairwise stitching (stitching)" );

		if ( masksNotUsed != null )
			System.out.println( masksNotUsed );

		System.out.println( "\nDebugging ViewDescriptions ... " );
		for ( final ViewId v : viewIdsGlobal )
		{
			System.out.println( "ViewId=" + Group.pvid( v ) );
			ViewDescription vd = dataGlobal.getSequenceDescription().getViewDescription( v );
			System.out.println( "ViewDescription=" + Group.pvid( vd ) );
			System.out.println( "ViewSetup=" + vd.getViewSetup() );
			System.out.println( "ViewSetup.getAttributes()=" + vd.getViewSetup().getAttributes() );
			System.out.println( "ViewSetup.getAttributes().size()=" + vd.getViewSetup().getAttributes().size() );
		}

		final long[] ds = Arrays.stream(downsampling.split(",")).map( st -> st.trim() ).mapToLong(Long::parseLong).toArray();

		System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): Downsampling used for stitching: " + Util.printCoordinates( ds ) );

		// get pairs to compare
		System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): Finding pairs to compute overlap ... " );

		final SpimDataFilteringAndGrouping< SpimData2 > grouping = new SpimDataFilteringAndGrouping<>( dataGlobal );
		grouping.addFilters( viewIdsGlobal.stream().map( vid -> dataGlobal.getSequenceDescription().getViewDescription( vid ) ).collect( Collectors.toList() ) );

		// Defaults for grouping
		// the default grouping by channels and illuminations
		final HashSet< Class <? extends Entity> > defaultGroupingFactors = new HashSet<>();
		defaultGroupingFactors.add( Illumination.class );
		defaultGroupingFactors.add( Channel.class );
		// the default comparision by tiles
		final HashSet< Class <? extends Entity> > defaultComparisonFactors = new HashSet<>();
		defaultComparisonFactors.add(Tile.class);
		// the default application along time points and angles
		final HashSet< Class <? extends Entity> > defaultApplicationFactors = new HashSet<>();
		defaultApplicationFactors.add( TimePoint.class );
		defaultApplicationFactors.add( Angle.class );

		grouping.getAxesOfApplication().addAll( defaultApplicationFactors );
		grouping.getGroupingFactors().addAll( defaultGroupingFactors );
		grouping.getAxesOfComparison().addAll( defaultComparisonFactors );

		List< ? extends Pair< ? extends Group< ? extends ViewId >, ? extends Group< ? extends ViewId > > > groupedPairs = grouping.getComparisons();

		final HashSet< net.imglib2.util.Pair< Integer, Integer > > vsComparisonPairs = AbstractRegistration.parseVsComparisonsFile( vsComparisonsFile );
		if ( vsComparisonPairs != null )
		{
			final int before = groupedPairs.size();
			groupedPairs = groupedPairs.stream().filter( pair ->
			{
				final int vsA = pair.getA().iterator().next().getViewSetupId();
				final int vsB = pair.getB().iterator().next().getViewSetupId();
				return vsComparisonPairs.contains( new ValuePair<>( Math.min( vsA, vsB ), Math.max( vsA, vsB ) ) );
			}).collect( Collectors.toList() );
			System.out.println( "vsComparisons filter: kept " + groupedPairs.size() + " of " + before + " stitching pairs." );
		}

		// remove non-overlapping comparisons
		final List< Pair< Group< ViewId >, Group< ViewId > > > removedPairs = TransformationTools.filterNonOverlappingPairs( (List)groupedPairs, dataGlobal.getViewRegistrations(), dataGlobal.getSequenceDescription() );
		System.out.println( new Date( System.currentTimeMillis() ) + ": Removed " + removedPairs.size() + " non-overlapping view-pairs for computing." );

		System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): For the following pairs pairwise stitching will be computed:");
		groupedPairs.forEach( pair -> System.out.println( "\t" + pair.getA() + " <=> " + pair.getB() ) );
		System.out.println( "(" + new Date( System.currentTimeMillis() ) + "): In total: " + groupedPairs.size() + " pair(s).");

		if ( groupedPairs.size() == 0 )
		{
			System.out.println( "no pairs to compare, stopping.");
			return null;
		}

		// setup parameters
		final boolean doSubpixel = !disableSubpixelResolution;
		final int numPeaks = this.peaksToCheck;
		final ActionType channelCombine = this.channelCombine;
		final ActionType illumCombine = this.illumCombine;

		final SparkConf conf = new SparkConf().setAppName("SparkPairwiseStitching");

		if (localSparkBindAddress)
		{
			conf.set("spark.driver.bindAddress", "127.0.0.1");
			conf.set("spark.driver.host", "localhost");
			org.apache.spark.util.Utils.setCustomHostname("localhost");
		}

		final JavaSparkContext sc = new JavaSparkContext(conf);
		sc.setLogLevel("ERROR");

		// plain copies of the groups (the dataset's ViewDescriptions cannot be serialized by Spark),
		// wrapped in Tuple2 since ValuePair is not Serializable
		final List< Tuple2< Group< ViewId >, Group< ViewId > > > tasks = Spark.toGroupViewIds( groupedPairs ).stream()
				.map( pair -> new Tuple2<>( pair.getA(), pair.getB() ) )
				.collect( Collectors.toList() );

		final JavaRDD<Tuple2<Group<ViewId>, Group<ViewId>>> rdd = sc.parallelize( tasks, Math.min( Spark.maxPartitions, tasks.size() ) );

		final JavaRDD<Tuple2<Tuple2<Group<ViewId>, Group<ViewId>>, Spark.SerializablePairwiseStitchingResult>> rddResults = rdd.map( groupPair ->
		{
			final SpimData2 data = Spark.getSparkJobSpimData2( xmlURI );
			final Pair<Group<ViewId>, Group<ViewId>> pair = new ValuePair<>( groupPair._1(), groupPair._2() );
			final ViewRegistrations vrs = data.getViewRegistrations();

			final PairwiseStitchingParameters params = new PairwiseStitchingParameters();
			params.doSubpixel = doSubpixel;
			params.peaksToCheck = numPeaks;

			final GroupedViewAggregator gva = new GroupedViewAggregator();
			//gva.addAction( ActionType.PICK_SPECIFIC, Illumination.class, new Illumination( 0 ) );
			//gva.addAction( ActionType.PICK_SPECIFIC, Illumination.class, new Illumination( 1 ) );
			gva.addAction( illumCombine, Illumination.class, null );
			gva.addAction( channelCombine, Channel.class, null );

			final ExecutorService serviceLocal = Executors.newFixedThreadPool( 1 );

			// TODO: do non-equal transformation registration when views within a group have differing transformations
			final ViewId firstVdA = pair.getA().iterator().next();
			final ViewId firstVdB = pair.getB().iterator().next();

			boolean nonTranslationsEqual = TransformTools.nonTranslationsEqual( vrs.getViewRegistration( firstVdA ), vrs.getViewRegistration( firstVdB ) );

			final Pair<Pair< AffineGet, Double >, RealInterval> result;

			// debug code for https://github.com/JaneliaSciComp/BigStitcher-Spark/issues/43
			System.out.println( "\nDebugging ViewDescriptions ... " );
			for ( final ViewId v : pair.getA() )
			{
				System.out.println( "ViewId=" + Group.pvid( v ) );
				ViewDescription vd = data.getSequenceDescription().getViewDescription( v );
				System.out.println( "ViewDescription=" + Group.pvid( vd ) );
				System.out.println( "ViewSetup=" + vd.getViewSetup() );
				System.out.println( "ViewSetup.getAttributes()=" + vd.getViewSetup().getAttributes() );
				System.out.println( "ViewSetup.getAttributes().size()=" + vd.getViewSetup().getAttributes().size() );
			}

			for ( final ViewId v : pair.getB() )
			{
				System.out.println( "ViewId=" + Group.pvid( v ) );
				ViewDescription vd = data.getSequenceDescription().getViewDescription( v );
				System.out.println( "ViewDescription=" + Group.pvid( vd ) );
				System.out.println( "ViewSetup=" + vd.getViewSetup() );
				System.out.println( "ViewSetup.getAttributes()=" + vd.getViewSetup().getAttributes() );
				System.out.println( "ViewSetup.getAttributes().size()=" + vd.getViewSetup().getAttributes().size() );
			}


			if (nonTranslationsEqual)
			{
				if ( PairwiseStitching.debug )
					System.out.println( "non translations equal" );
				result = TransformationTools.computeStitching(
						pair.getA(),
						pair.getB(),
						vrs,
						params,
						data.getSequenceDescription(),
						gva,
						ds,
						serviceLocal );
			}
			else
			{
				result = TransformationTools.computeStitchingNonEqualTransformations( 
						pair.getA(),
						pair.getB(),
						vrs,
						params,
						data.getSequenceDescription(),
						gva,
						ds,
						serviceLocal );
				if ( PairwiseStitching.debug )
					System.out.println( "non translations NOT equal, using virtually fused views for stitching" );
			}

			serviceLocal.shutdown();

			if ( result == null )
			{
				System.out.println( new Date( System.currentTimeMillis() ) + ": Compute pairwise: " + pair.getA() + " <> " + pair.getB() + ": No shift found." );

				return new Tuple2<>( groupPair, null );
			}
			else
			{
				System.out.println( new Date( System.currentTimeMillis() ) + ": Compute pairwise: " + pair.getA() + " <> " + pair.getB() + ": r=" + result.getA().getB() );

				AffineTransform3D resT = new AffineTransform3D();
				resT.preConcatenate( result.getA().getA() );

				final double oldTransformHash = PairwiseStitchingResult.calculateHash(
						vrs.getViewRegistration( pair.getA().getViews().iterator().next() ),
						vrs.getViewRegistration( pair.getB().getViews().iterator().next() ) );

				final PairwiseStitchingResult<ViewId> pairwiseStitchingResult =
						new PairwiseStitchingResult<>(
								new ValuePair<>(
										pair.getA(),
										pair.getB()),
								result.getB(),
								resT,
								result.getA().getB(),
								oldTransformHash );

				return new Tuple2<>( groupPair, new Spark.SerializablePairwiseStitchingResult( pairwiseStitchingResult ) );
			}
		});

		rddResults.cache();
		rddResults.count();

		final ArrayList< PairwiseStitchingResult< ViewId > > results = new ArrayList<>();

		System.out.println( "\nCollecting results\n" );

		for ( final Tuple2<Tuple2<Group<ViewId>, Group<ViewId>>, SerializablePairwiseStitchingResult> result : rddResults.collect() )
		{
			final Pair<Group<ViewId>, Group<ViewId>> pair = new ValuePair<>( result._1()._1(), result._1()._2() );

			if (result._2() != null )
			{
				final PairwiseStitchingResult< ViewId > r = result._2().deserialize();
				results.add( r );
				System.out.println( new Date( System.currentTimeMillis() ) + ": Compute pairwise: " + pair.getA() + " <> " + pair.getB() + ": r=" + r.r() );
			}
			else
			{
				System.out.println( new Date( System.currentTimeMillis() ) + ": Compute pairwise: " + pair.getA() + " <> " + pair.getB() + ": No shift found, skipping pair." );
			}

			// try to remove a -> b and b -> a, just to make sure
			dataGlobal.getStitchingResults().getPairwiseResults().remove( pair );
			dataGlobal.getStitchingResults().getPairwiseResults().remove( new ValuePair<>( pair.getB(), pair.getA() ) );
		}

		System.out.println( new Date( System.currentTimeMillis() ) + ": Remaining pairs: " + results.size() );


		// update StitchingResults with Results
		for ( final PairwiseStitchingResult< ViewId > psr : results )
		{
			if (psr == null)
				continue;

			dataGlobal.getStitchingResults().setPairwiseResultForPair(psr.pair(), psr );
		}

		//
		// now filter the results
		//
		final boolean doCorrelationFilter = true;
		final double minR = this.minR;
		final double maxR = this.maxR;

		final boolean doAbsoluteShiftFilter = maxShiftX != null || maxShiftY != null || maxShiftZ != null;
		final double[] maxShift = new double[] { 
				maxShiftX == null ? Double.MAX_VALUE : maxShiftX,
				maxShiftY == null ? Double.MAX_VALUE : maxShiftY,
				maxShiftZ == null ? Double.MAX_VALUE : maxShiftZ };

		final boolean doMagnitudeFilter = maxShiftTotal != null;
		final double maxMag = maxShiftTotal == null ? Double.MAX_VALUE : maxShiftTotal;

		System.out.println( new Date( System.currentTimeMillis() ) + ": Applying filter minR=" + minR );
		System.out.println( new Date( System.currentTimeMillis() ) + ": Applying filter maxR=" + maxR );

		if ( doAbsoluteShiftFilter )
			System.out.println( new Date( System.currentTimeMillis() ) + ": Applying filter shift in X/Y/Z=" + Util.printCoordinates( maxShift ) );

		if ( doMagnitudeFilter )
			System.out.println( new Date( System.currentTimeMillis() ) + ": Applying filter total max shift=" + maxMag );

		final FilteredStitchingResults fsr = new FilteredStitchingResults( dataGlobal.getStitchingResults(), null );

		if (doCorrelationFilter)
			fsr.addFilter(new FilteredStitchingResults.CorrelationFilter(minR, maxR));

		if (doAbsoluteShiftFilter)
			fsr.addFilter(new FilteredStitchingResults.AbsoluteShiftFilter(maxShift));

		if (doMagnitudeFilter)
			fsr.addFilter(new FilteredStitchingResults.ShiftMagnitudeFilter(maxMag));

		fsr.applyToWrappedAll();

		System.out.println( new Date( System.currentTimeMillis() ) + ": Remaining pairs after applying filters: " + fsr.getPairwiseResults().size() );

		sc.close();

		if (!dryRun)
		{
			System.out.println( "Saving resulting XML ... ");
			new XmlIoSpimData2().save( dataGlobal, xmlURI );
		}

		return null;
	}

	public static void main(final String... args)
	{
		System.out.println(Arrays.toString(args));
		System.exit(new CommandLine(new SparkPairwiseStitching()).execute(args));
	}
}

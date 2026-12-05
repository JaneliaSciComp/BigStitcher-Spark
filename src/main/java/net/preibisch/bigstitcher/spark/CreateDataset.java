package net.preibisch.bigstitcher.spark;

import java.io.Serializable;
import java.net.URI;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.concurrent.Callable;

import mpicbg.spim.data.SpimDataException;
import net.preibisch.bigstitcher.spark.abstractcmdline.AbstractBasic;
import net.preibisch.mvrecon.dataset.SpimDatasetBuilder;
import net.preibisch.mvrecon.fiji.spimdata.SpimData2;
import net.preibisch.mvrecon.fiji.spimdata.XmlIoSpimData2;
import picocli.CommandLine;
import picocli.CommandLine.Option;
import util.URITools;

/**
 * Command-line counterpart of BigStitcher's "Create Dataset".
 * view (every channel of a file becomes a view of its own): the image sizes come from Bio-Formats, the voxel sizes
 * from the files' metadata or {@code --voxelSize}, the attributes (angle, tile, illumination) from the command line.
 * The result is a new BigStitcher XML with the Bio-Formats file-list image loader, the view setups and the
 * calibration transforms, ready for {@code apply-transformation}, {@code resave}, {@code detect-interestpoints} and
 * the registration. Not a Spark job.
 */
public class CreateDataset extends AbstractBasic implements Callable<Void>, Serializable
{
	private static final long serialVersionUID = -5155338208494730656L;

	@Option(names = {"--input-path"}, required = true, description = "Path to the input images, e.g. /data/images/")
	private String inputPath = null;

	@Option(names = {"--input-pattern"}, description = "Glob pattern for input images, e.g. /data/images/*.tif")
	private String inputPattern = "*";

	@Option(names = {"--swap-xy"}, description = "Exchange the x and y stage positions read from the image metadata; applied before --flip-x / --flip-y (default: false)")
	private boolean swapXY = false;

	@Option(names = {"--flip-x"}, description = "Negate the x stage positions read from the image metadata (default: false)")
	private boolean flipX = false;

	@Option(names = {"--flip-y"}, description = "Negate the y stage positions read from the image metadata (default: false)")
	private boolean flipY = false;

	@Option(names = {"--voxelSizeX"}, description = "Voxel size in x for all views, replacing the one read from the image metadata (default: the metadata's)")
	private Double voxelSizeX = null;

	@Option(names = {"--voxelSizeY"}, description = "Voxel size in y for all views, replacing the one read from the image metadata (default: the metadata's)")
	private Double voxelSizeY = null;

	@Option(names = {"--voxelSizeZ"}, description = "Voxel size in z for all views, replacing the one read from the image metadata (default: the metadata's)")
	private Double voxelSizeZ = null;

	@Option(names = {"--voxelSizeUnit"}, description = "Unit of the voxel sizes for all views, replacing the one read from the image metadata (default: the metadata's)")
	private String voxelSizeUnit = null;

	@Override
	public Void call() throws Exception {
		this.setRegion();

		SpimData2 spimData = createDataset();

		URI xmlURI = URITools.toURI(xmlURIString);

		System.out.println("Save spimData with original tiles to " + xmlURI);
		prepareSaveLocation(xmlURI);
		new XmlIoSpimData2().save(spimData, xmlURI);

		return null;
	}

	private SpimData2 createDataset() {
		SpimDatasetBuilder spimDatasetBuilder = new SpimDatasetBuilder(inputPattern)
				.transformStagePositions(swapXY, flipX, flipY)
				.overrideVoxelSize(voxelSizeX, voxelSizeY, voxelSizeZ, voxelSizeUnit);
		return spimDatasetBuilder.createDataset(URITools.toURI(inputPath));
	}

	private void prepareSaveLocation(URI xmlURI) {
		if (URITools.isFile( xmlURI )) {
			Path xmlPath = Paths.get(xmlURI);
			// create parent directories if necessary
			if ( !xmlPath.getParent().toFile().exists() ) {
				if (!xmlPath.getParent().toFile().mkdirs()) {
					// log the error but continue
					// if the directory wasn't create it will fail later when trying to write the file
					System.out.println("Failed to create parent directory for " + xmlURI);
				}
			}
		}
	}

	public static void main(final String... args) throws SpimDataException {
		System.out.println(Arrays.toString(args));

		System.exit(new CommandLine(new CreateDataset()).execute(args));
	}
}

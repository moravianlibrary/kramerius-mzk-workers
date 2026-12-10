package cz.mzk.kramerius.harvest;

import cz.incad.kramerius.utils.conf.KConfiguration;
import org.ceskaexpedice.processplatform.common.model.ProcessState;
import org.ceskaexpedice.processplatform.worker.client.ManagerClientFactory;
import org.ceskaexpedice.processplatform.worker.config.ProcessConfiguration;
import org.ceskaexpedice.processplatform.worker.config.WorkerConfiguration;

import java.util.Arrays;
import java.util.List;

/**
 * Parameters and configuration shared by the harvest processes.
 */
public final class ProcessSupport {

    private ProcessSupport() {
    }

    /**
     * A blank value is rejected, because treating it as no limit would start a run over the whole store.
     */
    public static List<String> parsePaths(String paths) {
        if (paths == null) {
            return List.of();
        }
        List<String> prefixes = Arrays.stream(paths.split(","))
                .map(String::trim)
                .map(path -> path.replaceFirst("^/+", ""))
                .filter(path -> !path.isEmpty())
                .toList();
        if (prefixes.isEmpty()) {
            throw new IllegalArgumentException("Parameter 'paths' has no path prefix: '" + paths + "'");
        }
        return prefixes;
    }

    /**
     * String, because the worker cannot instantiate an omitted Integer parameter.
     */
    public static int parseThreads(String threads) {
        return threads != null ? Integer.parseInt(threads.trim()) : Math.max(1, Runtime.getRuntime().availableProcessors() - 2);
    }

    /**
     * One walker by default, so the store is walked as before unless asked otherwise.
     */
    public static ScanThreads parseScanThreads(String threads, String walkThreads) {
        return new ScanThreads(walkThreads != null ? Integer.parseInt(walkThreads.trim()) : 1, parseThreads(threads));
    }

    public static String requiredProperty(String key) {
        String value = KConfiguration.getInstance().getProperty(key);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Missing configuration key '" + key + "'");
        }
        return value;
    }

    /**
     * @return the base URL and the collection of a URL like http://host/solr/collection
     */
    public static String[] splitSolrUrl(String url) {
        String trimmed = url.replaceFirst("/+$", "");
        int collectionIndex = trimmed.lastIndexOf('/');
        return new String[]{trimmed.substring(0, collectionIndex), trimmed.substring(collectionIndex + 1)};
    }

    /**
     * Throwing WarningException does not work: PluginStarter calls the process through Method.invoke,
     * which wraps it in InvocationTargetException, so its catch block misses it and the process ends as FAILED.
     * Reports WARNING directly and exits, because PluginStarter would set FINISHED after a normal return.
     */
    public static void finishWithWarning() {
        WorkerConfiguration workerConfig = WorkerConfiguration.decodeWorkerConfig();
        ProcessConfiguration processConfig = ProcessConfiguration.getProcessConfig();
        ManagerClientFactory.createManagerClient(workerConfig)
                .updateProcessState(processConfig.get(ProcessConfiguration.PROCESS_ID_KEY), ProcessState.WARNING);
        System.out.flush();
        System.err.flush();
        System.exit(0);
    }
}

package cz.mzk.kramerius.harvest;

import org.apache.solr.client.solrj.SolrServerException;
import org.w3c.dom.Document;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;

/**
 * Indexes something from each FOXML of a {@link ObjectScan} into its own Solr collection, with its own state.
 * {@link #object} and {@link #corrupted} are called from several threads at once.
 */
public interface ObjectHarvest {

    /**
     * Called once before the walk.
     *
     * @param modifiedSince overrides the last successful run, null to use it
     * @return objects modified before this are left out, {@link Instant#EPOCH} for all of them
     */
    Instant begin(boolean full, Instant modifiedSince, boolean wholeStore) throws IOException, SolrServerException;

    /**
     * @param foxml parsed namespace-aware
     */
    void object(String pid, Path file, Document foxml);

    /**
     * The FOXML is not well-formed.
     */
    void corrupted(String pid, Path file, Exception e);

    /**
     * @return true after a Solr call failed for good, which stops the walk
     */
    boolean solrFailed();

    /**
     * Called once after the walk, also after one that stopped early.
     *
     * @param complete false if the walk stopped early or missed objects, which must not be recorded as a successful run
     * @return the number of problems that end the process as WARNING
     * @throws IOException if this harvest had failures, after sending what it could
     */
    long end(boolean complete) throws IOException, SolrServerException;
}

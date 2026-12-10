package cz.mzk.kramerius.harvest;

/**
 * Threads of an object store scan.
 *
 * @param walkers threads walking the top-level directories of the store in parallel
 * @param readers threads reading and parsing the FOXML the walkers select
 */
public record ScanThreads(int walkers, int readers) {

    public ScanThreads {
        if (walkers < 1 || readers < 1) {
            throw new IllegalArgumentException("A scan needs at least one walker and one reader thread, not "
                    + walkers + " and " + readers);
        }
    }
}

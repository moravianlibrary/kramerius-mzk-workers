package cz.mzk.kramerius.plugin.scan;

import org.ceskaexpedice.processplatform.api.AbstractPluginSpi;

import java.util.Set;

public class ObjectScanSPI extends AbstractPluginSpi {

    @Override
    public String getMainClass() {
        return ObjectScanStarter.class.getName();
    }

    @Override
    public Set<String> getScheduledProfiles() {
        return Set.of();
    }
}

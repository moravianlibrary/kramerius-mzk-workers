package cz.mzk.kramerius.plugin.alto;

import org.ceskaexpedice.processplatform.api.AbstractPluginSpi;

import java.util.Set;

public class AltoSPI extends AbstractPluginSpi {

    @Override
    public String getMainClass() {
        return AltoStarter.class.getName();
    }

    @Override
    public Set<String> getScheduledProfiles() {
        return Set.of();
    }
}

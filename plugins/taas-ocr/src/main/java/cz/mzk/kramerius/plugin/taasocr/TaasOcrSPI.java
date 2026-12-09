package cz.mzk.kramerius.plugin.taasocr;

import org.ceskaexpedice.processplatform.api.AbstractPluginSpi;

import java.util.Set;

public class TaasOcrSPI extends AbstractPluginSpi {

    @Override
    public String getMainClass() {
        return TaasOcrStarter.class.getName();
    }

    @Override
    public Set<String> getScheduledProfiles() {
        return Set.of();
    }
}

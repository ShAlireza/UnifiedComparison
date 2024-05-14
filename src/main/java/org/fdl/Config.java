package org.fdl;

public class Config {
    private String kernelsDir;
    private static Config config = null;

    private Config() {
        init();
    }

    public static Config getInstance() {
        if (config == null) {
            config = new Config();
        }
        return config;
    }

    private void init() {
        kernelsDir = System.getenv("KERNELS_DIR");
    }

    public String getKernelsDir() {
        return kernelsDir;
    }
}

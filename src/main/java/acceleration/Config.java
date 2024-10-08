package acceleration;

public class Config {
    private String kernelsDir;
    private int backendIndex;
    private int deviceIndex;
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
        backendIndex = Integer.parseInt(System.getenv("BACKEND_INDEX"));
        deviceIndex = Integer.parseInt(System.getenv("DEVICE_INDEX"));
    }

    public String getKernelsDir() {
        return kernelsDir;
    }

    public int getBackendIndex() {
        return backendIndex;
    }

    public int getDeviceIndex() {
        return deviceIndex;
    }
}

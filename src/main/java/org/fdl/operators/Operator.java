package org.fdl.operators;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.Utils;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.TornadoDeviceType;
import uk.ac.manchester.tornado.api.enums.TornadoVMBackendType;
import uk.ac.manchester.tornado.api.runtime.TornadoRuntime;

public abstract class Operator implements Iterable<InternalRow>, Runnable {
    protected boolean runCPU;
    public void run() {
    }

    protected TornadoDevice getDevice() {
        TornadoDevice device = null;
        TornadoDeviceType deviceType = this.runCPU ? TornadoDeviceType.CPU : TornadoDeviceType.GPU;
        System.out.println("runCPU: " + this.runCPU);
        System.out.println(deviceType);
        try {
            device = Utils.getDevice(
                    TornadoRuntime.getTornadoRuntime(),
                    TornadoVMBackendType.OPENCL,
                    deviceType
            );
        } catch (Exception e) {
            e.printStackTrace();
            System.exit(1);
        }
        System.out.println("---- Device Info ----");
        System.out.println("Device Name: " + device.getDeviceName());
        System.out.println("Device Type: " + device.getDeviceType());

        return device;
    }
}

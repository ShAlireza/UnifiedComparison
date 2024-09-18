package org.fdl.operators;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.Config;
import org.fdl.Utils;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.TornadoDeviceType;
import uk.ac.manchester.tornado.api.enums.TornadoVMBackendType;
import uk.ac.manchester.tornado.api.runtime.TornadoRuntime;

public abstract class Operator implements Iterable<InternalRow>, Runnable {
    protected boolean runCPU;

    //    public OperatorMetrics metrics; // TODO: create a new class for holding all metrics.
//    public String results; // TODO: create a new class  for holding output results;
    abstract public void run();

//    abstract public void validate(); // TODO: implement validate function for all operators

//    protected TornadoDevice getDevice() {
//        TornadoDevice device = null;

//        TornadoDeviceType deviceType = this.runCPU ? TornadoDeviceType.CPU : TornadoDeviceType.GPU;

//        try {
//            device = Utils.getDevice(
//                    TornadoRuntime.getTornadoRuntime(),
//                    TornadoVMBackendType.OPENCL,
//                    deviceType
//            );
//            return device;
//        } catch (Exception e) {
//            e.printStackTrace();
//        }
//        deviceType = TornadoDeviceType.ALL;

//        try {
//            device = Utils.getDevice(
//                    TornadoRuntime.getTornadoRuntime(),
//                    TornadoVMBackendType.OPENCL,
//                    deviceType
//            );
//        } catch (Exception e) {
//            e.printStackTrace();
//            System.exit(1);
//        }
//        System.out.println("---- Device Info ----");
//        System.out.println("Device Name: " + device.getDeviceName());
//        System.out.println("Device Type: " + device.getDeviceType());

//        return device;
//    }

    protected TornadoDevice getDevice() {
        TornadoDevice device = Utils.getDevice(
                TornadoRuntime.getTornadoRuntime(),
                Config.getInstance().getBackendIndex(),
                Config.getInstance().getDeviceIndex()
        );

//        System.out.println("---- Device Info ----");
//        System.out.println("Device Name: " + device.getDeviceName());
//        System.out.println("Device Type: " + device.getDeviceType());

        return device;
    }
}

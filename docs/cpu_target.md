# Table of contents
1. [Introduction](#introduction)
2. [Requirements](#requirements)
	1. [Hardware](#chardwarespec)
	2. [Software](#csoftwarespec)
3. [Run and Test](#run)
# CPU as TornadoVM Target<a name="introduction"></a>

In this document we breifly discuss how use intel CPUs as a target for TornadoVM with OpenCL backend.

# Requirements <a name="requirements"></a>

## Hardware  <a name="chardwarespec"></a>
First of all you need to make sure your intel cpu is supporting OpenCL backend. You can find the supported platforms in [this](https://github.com/intel/compute-runtime) github repo. Following is an offline list of supported platforms at the time of writing this document.

|Platform|OpenCL|Level Zero|
|--------|:----:|:--------:|
|Intel Core Processors with Gen8 graphics devices (formerly Broadwell)| 3.0 | - |
|Intel Core Processors with Gen9 graphics devices (formerly Skylake, Kaby Lake, Coffee Lake)| 3.0 | Y |
|Intel Atom Processors with Gen9 graphics devices (formerly Apollo Lake, Gemini Lake)| 3.0 | - |
|Intel Core Processors with Gen11 graphics devices (formerly Ice Lake)| 3.0 | Y |
|Intel Atom Processors with Gen11 graphics devices (formerly Elkhart Lake)| 3.0 | - |
|Intel Core Processors with Gen12 graphics devices (formerly Tiger Lake, Rocket Lake, Alder Lake)| 3.0 | Y |


## Software <a name="csoftwarespec"></a>
Now we need to install OpenCL drivers and header files. We can install them by running following commands in Ubunutu:

```bash
sudo apt update
sudo apt install intel-opencl-icd ocl-icd-opencl-dev ocl-icd-libopencl1
```
The TornadoVM also should be built with only OpenCL backend. Then we need to install the provided packages from intel for using OpenCL on their CPUs. All of the related packages can be found on [this](https://github.com/intel/compute-runtime/releases) link. You can install the packages from the latest release. Here is an example installation procedure of the latest release to the time of writing this document:

```bash
mkdir neo
cd neo

wget https://github.com/intel/intel-graphics-compiler/releases/download/igc-1.0.15985.7/intel-igc-core_1.0.15985.7_amd64.deb
wget https://github.com/intel/intel-graphics-compiler/releases/download/igc-1.0.15985.7/intel-igc-opencl_1.0.15985.7_amd64.deb
wget https://github.com/intel/compute-runtime/releases/download/24.05.28454.6/intel-level-zero-gpu-dbgsym_1.3.28454.6_amd64.ddeb
wget https://github.com/intel/compute-runtime/releases/download/24.05.28454.6/intel-level-zero-gpu_1.3.28454.6_amd64.deb
wget https://github.com/intel/compute-runtime/releases/download/24.05.28454.6/intel-opencl-icd-dbgsym_24.05.28454.6_amd64.ddeb
wget https://github.com/intel/compute-runtime/releases/download/24.05.28454.6/intel-opencl-icd_24.05.28454.6_amd64.deb
wget https://github.com/intel/compute-runtime/releases/download/24.05.28454.6/libigdgmm12_22.3.11_amd64.deb

sudo dpkg -i *.deb
```

Now we need to install oneAPI toolkit provided by intel. You can use [this](https://www.intel.com/content/www/us/en/developer/articles/guide/installation-guide-for-oneapi-toolkits.html) link to install the latest version of toolkit on your server. Here are the commands to install latest version of toolkit to the time of writing this document:

```bash
wget https://registrationcenter-download.intel.com/akdlm/IRC_NAS/163da6e4-56eb-4948-aba3-debcec61c064/l_BaseKit_p_2024.0.1.46_offline.sh

sudo sh ./l_BaseKit_p_2024.0.1.46_offline.sh
```

# Run and Test Setup <a name="run"></a>

Whenever you wanna use CPU as a target you need to run the following command to set some env vars to make toolkit binaries accessible from shell and other processes:

```bash
source /opt/intel/oneapi/setvars.sh
```
Then you can list the available devices and see the intel CPU as an OpenCL target, Yaaay!

![CPU target in list of devices](./statics/tornado_devices_cpu.png)


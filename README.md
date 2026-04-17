#  OS-Jackfruit: Supervised Multi-Container Runtime

##  Team Information

* **Pranav Shashikiran Atreya** – PES2UG24CS912
* **Yash Raghavendra A** – PES2UG24CS913

**Course:** UE24CS242B - Operating Systems (4th Semester)

---

##  Architecture Overview

OS-Jackfruit is a lightweight multi-container runtime built in C. It features a persistent user-space supervisor daemon that manages isolated processes, along with a custom Linux Kernel Module (LKM) for real-time memory monitoring and enforcement.

---

##  Core Capabilities

###  Process Isolation

* Implemented using `clone()` with:

  * `CLONE_NEWPID`
  * `CLONE_NEWUTS`
  * `CLONE_NEWNS`

###  Filesystem Isolation

* Achieved using `chroot()` to restrict containers within their root filesystem

###  Concurrent Logging

* Thread-safe **bounded-buffer (producer-consumer)** model
* Captures container stdout/stderr reliably

###  Kernel Memory Enforcement

* Tracks **RSS (Resident Set Size)**
* Supports:

  * **Soft limit** → warning
  * **Hard limit** → process termination (`SIGKILL`)

---

##  Setup & Execution

###  Prerequisites

* Ubuntu 22.04 / 24.04 VM
* Secure Boot **OFF**
* Linux headers installed:

```bash
sudo apt install linux-headers-$(uname -r)
```

---

##  Build & Initialization

```bash
make
sudo insmod monitor.ko
ls -l /dev/container_monitor
```

---

## Execution (Two-Terminal Setup)

###  Terminal 1 – Supervisor

```bash
sudo ./engine supervisor ./rootfs-base
```

---

###  Terminal 2 – CLI

#### Start Containers

```bash
sudo ./engine start alpha ./rootfs-alpha /bin/sh --soft-mib 20 --hard-mib 30
sudo ./engine start beta ./rootfs-beta /bin/sh --soft-mib 20 --hard-mib 30
```

#### View Metadata

```bash
sudo ./engine ps
```

#### Run Workload

```bash
cp cpu_hog rootfs-alpha/
sudo ./engine start alpha ./rootfs-alpha ./cpu_hog --soft-mib 20 --hard-mib 30
sudo ./engine logs alpha
```

#### Memory Enforcement Demo

```bash
cp memory_hog rootfs-alpha/
sudo ./engine start alpha ./rootfs-alpha ./memory_hog --soft-mib 20 --hard-mib 30
sudo dmesg | tail
```

---

##  Clean Teardown

```bash
sudo pkill engine
sudo rmmod monitor
make clean
```

---

## Engineering Analysis

###  Isolation Mechanisms

* Uses Linux namespaces via `clone()`
* `chroot()` ensures filesystem isolation
* Containers share kernel but remain logically isolated

---

###  Supervisor Design

* Persistent parent process manages containers
* Tracks PID, state, and limits
* Uses `waitpid()` to prevent zombie processes

---

###  IPC & Synchronization

Two communication paths:

1. **CLI ↔ Supervisor**

   * Unix Domain Sockets (`/tmp/mini_runtime.sock`)

2. **Container Logs**

   * `pipe()` + bounded-buffer model
   * Uses `pthread_mutex` and condition variables

---

###  Memory Enforcement

* Kernel module tracks RSS
* Soft limit → warning (visible in `dmesg`)
* Hard limit → process termination (`SIGKILL`)
* Implemented in kernel space for reliability

---

###  Scheduling Behavior

* Demonstrates Linux **Completely Fair Scheduler (CFS)**
* Lower nice value → more CPU time
* Observed using CPU-bound workloads

---

##  Design Decisions

###  IPC Choice: Socket vs FIFO

* **Chosen:** Unix Domain Sockets
* **Reason:** Supports bidirectional communication

###  Kernel Locking: Mutex vs Spinlock

* **Chosen:** Mutex
* **Reason:** Safer for longer operations like RSS tracking

---

##  Project Structure

```
boilerplate/
├── engine.c
├── monitor.c
├── monitor_ioctl.h
├── Makefile
├── cpu_hog.c
├── memory_hog.c
├── io_pulse.c
```

---

##  Key Learnings

* Process and namespace isolation
* Kernel-user communication (`ioctl`)
* Thread synchronization
* Memory monitoring (RSS)
* Scheduling behavior in Linux

---

##  Conclusion

This project demonstrates a functional multi-container runtime with supervisor-based control and kernel-level monitoring. It successfully integrates process management, IPC, logging, memory enforcement, and scheduling analysis, providing a strong foundation for understanding modern container systems like Docker.

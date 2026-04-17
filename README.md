OS-Jackfruit: Supervised Multi-Container Runtime
1. Team Information
Pranav Shashikiran Atreya - PES2UG24CS912
Yash Raghavendra A - PES2UG24CS913
Course: UE24CS242B - Operating Systems (4th Semester)
2. Architecture Overview
OS-Jackfruit is a lightweight, multi-container runtime built in C. It features a persistent user-space supervisor daemon that manages isolated child processes, coupled with a custom Linux Kernel Module (LKM) for real-time memory enforcement.

Core Capabilities:

Process Isolation: Achieved via clone() system calls utilizing CLONE_NEWPID, CLONE_NEWUTS, and CLONE_NEWNS.
Filesystem Isolation: Implemented via chroot() to trap containers within specific rootfs directory trees.
Concurrent Logging: A thread-safe, bounded-buffer producer-consumer pipeline capturing container stdout/stderr without data loss.
Kernel Memory Enforcement: An LKM that tracks Resident Set Size (RSS) and enforces configurable Soft (Warning) and Hard (SIGKILL) memory limits.
3. Build, Load, and Run Instructions
Environment Prerequisites
Ubuntu 22.04 or 24.04 VM
Secure Boot OFF (Required for loading the Kernel Module)
Linux Headers installed (sudo apt install linux-headers-$(uname -r))
Build & Initialization
# Compile the user-space engine and kernel module
make

# Insert the memory monitor into the kernel
sudo insmod monitor.ko

# Verify the kernel device is active
ls -l /dev/container_monitor
Execution (Two-Terminal Setup)
Terminal 1: The Supervisor Daemon

# Start the long-running supervisor
sudo ./engine supervisor ../rootfs-base
Terminal 2: The CLI Client

# Launch containers with isolated filesystems
sudo ./engine start alpha ../rootfs-alpha /bin/sh
sudo ./engine start beta ../rootfs-beta /bin/sh

# View tracked container metadata (PIDs, State)
sudo ./engine ps

# Run a workload and view bounded-buffer logs
sudo ./engine start gamma ../rootfs-alpha /cpu_hog
cat logs/gamma.log

# Stop containers
sudo ./engine stop alpha
sudo ./engine stop beta
Clean Teardown
# Kill the supervisor process
sudo pkill engine

# Unload the kernel module
sudo rmmod monitor

# Clean build artifacts
make clean
4. Engineering Analysis
Isolation Mechanisms
Our runtime achieves process and filesystem isolation by leveraging Linux namespaces via the clone() system call. We utilize CLONE_NEWPID to give the container its own isolated process ID tree (where the container's init process is PID 1), CLONE_NEWUTS for hostname isolation, and CLONE_NEWNS for mount namespace isolation. Filesystem isolation is enforced using chroot(), trapping the process inside a specific rootfs directory so it cannot access the host's root filesystem. Despite this user-space isolation, all containers still share the host's underlying OS kernel and hardware resources.

Supervisor and Process Lifecycle
A long-running parent supervisor is critical for maintaining persistent state and metadata across multiple ephemeral containers. When a start command is received, the supervisor uses clone() to spawn a child process. The supervisor tracks the child's host PID, limits, and state in a thread-safe metadata structure. When a container terminates, the supervisor handles the SIGCHLD signal to reap the process, preventing resource leaks and zombie processes (verified via ps aux | grep defunct).

IPC, Threads, and Synchronization
This system relies on two distinct IPC mechanisms operating simultaneously:

Control Path (CLI to Supervisor): We utilized Unix Domain Sockets (/tmp/mini_runtime.sock) to pass control_request_t structs bi-directionally.
Logging Path (Container to Supervisor): We use anonymous pipes (pipe()).
To prevent race conditions when multiple containers write logs simultaneously, we implemented a Bounded-Buffer synchronization model. Producer threads read from the pipes and use pthread_mutex_lock alongside pthread_cond_wait to block insertion if the buffer is full. A Consumer thread safely pops these items and writes them to disk, ensuring no log lines are dropped or interleaved.

Memory Management and Enforcement
The kernel module tracks the Resident Set Size (RSS), which measures the exact amount of physical RAM currently allocated to a process, ignoring swapped memory.

Soft Limits act as a diagnostic threshold, emitting a KERN_WARNING to dmesg without interrupting the process.
Hard Limits act as a strict safety boundary; exceeding it triggers a SIGKILL directly from kernel space. This enforcement must reside in kernel space rather than user space because the kernel has direct, un-blockable access to the task_struct and mm_struct, allowing it to instantly terminate a rogue process before it causes a system-wide Out-Of-Memory (OOM) panic.
Scheduling Behavior
Linux uses the Completely Fair Scheduler (CFS). In our experiments, we launched two cpu_hog processes simultaneously. By assigning one container a higher priority (nice value of -5) and the other a lower priority (nice value of 10), the CFS allocated a larger proportion of CPU timeslices to the higher-priority process. Consequently, the -5 nice container accumulated CPU cycles significantly faster than the 10 nice container, demonstrating the scheduler's weighting mechanism for fairness and throughput.

5. Design Decisions and Tradeoffs
CLI IPC Mechanism: Unix Domain Sockets vs FIFOs

Decision: We chose Unix Domain Sockets over Named Pipes (FIFOs) for the CLI-to-Supervisor communication.
Tradeoff: Sockets require more boilerplate code for binding and connecting compared to a simple FIFO file.
Justification: Sockets allow for bidirectional communication, enabling the supervisor to send a confirmation status and message back to the CLI client natively.
Kernel Synchronization: Mutex vs Spinlock

Decision: We used a DEFINE_MUTEX instead of a spinlock to protect the kernel's linked list of monitored containers.
Tradeoff: A mutex can put the thread to sleep, incurring context-switching overhead, whereas a spinlock is faster for extremely short critical sections.
Justification: Reading the RSS involves calling get_mm_rss(), which is a slightly heavier operation. Using a mutex ensures we do not burn CPU cycles spinning if the lock is held, which is safer for a periodic timer callback running alongside ioctl registrations.

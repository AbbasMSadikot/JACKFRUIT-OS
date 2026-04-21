# JACKFRUIT-OS

Task 1: Multi-container supervision  
Two containers are executed concurrently under a single supervisor process. This demonstrates that the runtime supports managing multiple containers simultaneously while maintaining isolation and proper lifecycle control.



Task 2: Metadata tracking  
The `engine ps` command displays container metadata including container ID, host PID, current state, exit code, and signal. This confirms that the supervisor correctly tracks and maintains container lifecycle information.

Task 3: Bounded-buffer logging  
Container output from stdout and stderr is captured through pipes, inserted into a bounded buffer using a producer-consumer model, and written to persistent log files. This ensures no data loss and safe concurrent logging.

Task 4: CLI and IPC  
CLI commands such as `engine start` are issued by the user and transmitted to the supervisor via an IPC mechanism. The supervisor processes the request and returns a response, demonstrating successful communication between client and daemon.

Task 5: Soft-limit warning  
The kernel module monitors the memory usage (RSS) of containers. When the usage exceeds the configured soft limit, a warning is logged without terminating the process, indicating threshold awareness.

Task 6: Hard-limit enforcement  
When the container exceeds the configured hard memory limit, the kernel module enforces termination by sending a SIGKILL signal. This ensures strict memory control and system protection.

Task 7: Scheduling experiment  
Two containers run different workloads concurrently: a CPU-bound process and an I/O-bound process. This demonstrates how the Linux scheduler allocates CPU time, ensuring fairness and responsiveness across different workload types.

Task 8: Clean teardown  
After stopping all containers and terminating the supervisor, no residual processes remain. This confirms proper cleanup, correct process reaping, and absence of zombie processes.

Group Project 3: Banker's Algorithm
Course: CECS 326 – Operating Systems

This program is a C++ implementation of the Banker's Algorithm, a deadlock avoidance algorithm. It simulates resource allocation for 5 processes and 3 resource types to determine if the system remains in a "Safe State."

Algorithm Logic:Need Matrix: Calculated as Need[i][j] = Max[i][j] - Allocation[i][j].Safety Algorithm: Scans for a safe sequence where every process can finish.Resource-Request Algorithm: Validates requests and performs an automatic rollback if a request leads to an unsafe state.

Requirements:
Compiler: g++ (GNU C++ Compiler)

Build Tools: build-essential package

If the compiler is not installed, run:

--
sudo apt update && sudo apt install build-essential
--

To Compile:
--
g++ -o bankers main.cpp
--

To Run:
--
./bankers
--

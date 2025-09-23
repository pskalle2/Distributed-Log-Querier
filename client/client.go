package main

import (
	"bufio" 
	"fmt" 
	"log" 
	"net/rpc" 
	"os" 
	"strconv" 
	"strings" 
	"sync" 
	"time" 
)

// GrepRequest defines the structure for a grep request.
type GrepRequest struct {
	SearchPattern []string
}

// GrepResponse defines the structure for a grep response.
type GrepResponse struct {
	Lines []string
}

// ServerResult encapsulates the response from a single server, including errors.
type ServerResult struct {
	Address string
	Count   int
	Lines   []string
	Error   error
}

/*
func main(): This is the entry point for the client. It takes command-line arguments,
concurrently sends grep requests to multiple servers (VMs), summarizes the results, and 
then enters an interactive loop for users to view detailed grep output.
*/
func main() {
	const serverPort = "60000"

	// Check for number of arguments.
	if len(os.Args) < 3 {
		log.Fatalf("Usage: go run client.go <n> <grep_options_and_pattern>")
	}
	n, err := strconv.Atoi(os.Args[1])
	if err != nil {
		log.Fatalf("Invalid number for n: %v", err)
	}

	// This is the grep pattern and options from command line arguments.
	grepArgs := os.Args[2:]

	// Creates a list of server addresses based on the number of VMs from the command line.
	var serverAddresses = make([]string, n)
	for i := range serverAddresses {
		vmNum := fmt.Sprintf("%02d", i+1)
		serverAddresses[i] = "fa25-cs425-78" + vmNum + ".cs.illinois.edu:" + serverPort
	}

	// Prepares the RPC request and a channel to collect the grep output results.
	request := &GrepRequest{SearchPattern: grepArgs}
	resultsChan := make(chan ServerResult, len(serverAddresses))
	var wg sync.WaitGroup

	// Start the timer to measure query latency.
	clock_start := time.Now()

	// Query all servers concurrently.
	for _, addr := range serverAddresses {
		wg.Add(1)
		go func(address string) {
			defer wg.Done()
			client, err := rpc.Dial("tcp", address)
			if err != nil {
				resultsChan <- ServerResult{Address: address, Error: err}
				return
			}
			defer client.Close()

			var response GrepResponse
			err = client.Call("GrepRPCService.Grep", request, &response)
			if err != nil {
				resultsChan <- ServerResult{Address: address, Error: err}
				return
			}
			resultsChan <- ServerResult{Address: address, Count: len(response.Lines), Lines: response.Lines}
		}(addr)
	}

	// Close the results channel once all goroutines are done.
	go func() {
		wg.Wait()
		close(resultsChan)
	}()

	// Process results and print the summary to the terminal in order of counts per VM and then total counts
	totalLines := 0
	allResults := make(map[string]ServerResult)
	fmt.Println("--- Line Counts per VM ---")
	for result := range resultsChan {
		if result.Error != nil {
			fmt.Printf("%s: ERROR - %v\n", result.Address, result.Error)
		} else {
			fmt.Printf("%s: %d lines\n", result.Address, result.Count)
			totalLines += result.Count
			allResults[result.Address] = result
		}
	}
	fmt.Printf("\nTotal matching lines: %d\n", totalLines)
	clock_end := time.Now()
	fmt.Printf("Total time taken: %v\n\n", clock_end.Sub(clock_start))

	// Loop to allow user to view detailed output from specific VMs via interacting on the terminal.
	scanner := bufio.NewScanner(os.Stdin)
	for {
		fmt.Printf("Enter the VM numbers (1-%d) to see its output, separated by spaces, or 'q' to quit: ", n)
		scanner.Scan()
		input := strings.Fields(scanner.Text())

		if input[0] == "q" {
			fmt.Println("Exiting.")
			break
		}
		for _, vmStr := range input {
			vmNum, err := strconv.Atoi(vmStr)
			if err != nil || vmNum < 1 || vmNum > n {
				fmt.Printf("Invalid input. Please enter a number between 1 and %d, or 'q'.\n\n", n)
				continue
			}

			// Construct the address from the user's input number
			addressKey := fmt.Sprintf("fa25-cs425-78%02d.cs.illinois.edu:%s", vmNum, serverPort)

			if result, ok := allResults[addressKey]; ok {
				fmt.Printf("\n--- Detailed Output from VM %d ---\n", vmNum)
				if result.Count > 0 {
					for _, line := range result.Lines {
						fmt.Println(line)
					}
				} else {
					fmt.Println("No matching lines were found on this VM.")
				}
			} else {
				fmt.Printf("\nCould not retrieve results for VM %d (it may have been offline).\n", vmNum)
			}
		}
		fmt.Println("--- End of Output ---")
		fmt.Println() 
	}
}
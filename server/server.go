package main

import (
	"fmt" 
	"log" 
	"net" 
	"net/rpc" 
	"os/exec" 
	"path/filepath" 
	"strings" 
)

// GrepReq defines the structure for a grep request sent by a client.
type GrepReq struct {
	SearchPattern []string
}

// GrepResp defines the structure for a grep response to send back to the client.
type GrepResp struct {
	Lines []string
}

// GrepRPCService defines the struct to use RPC methods on.
type GrepRPCService struct{}

/* func (g *GrepRPCService) Grep(...): This function will take in data from the client and fill the
the grep command, and will use RPCs to send the response back to the client.
*/
func (g *GrepRPCService) Grep(req *GrepReq, res *GrepResp) error {
	logFiles, err := filepath.Glob("*.log") // Finds all log files in the current directory.
	
	// Stops execution of this function if there is an error with finding log files.
	if err != nil {
		return fmt.Errorf("error finding log files: %w", err)
	}

	// Stops execution of this function if no log files can be found.
	if len(logFiles) == 0 {
		res.Lines = []string{}
		return nil
	}

	/* Iterates over each log file and executes the grep command with the provided search pattern from
	the client. Accumulates the output for each log file, and stores in the results slice.
	*/
	var allMatchingLines []string
	for _, logFile := range logFiles {
		args := append(req.SearchPattern, logFile)
		cmd := exec.Command("grep", args...)
		output, err := cmd.CombinedOutput()

		/* If grep returns exit code 1, it means no matches were found. We can ignore this error and move on.
		For other errors, we log them in the results slice and move on.
		*/
		if err != nil {
			if exitError, ok := err.(*exec.ExitError); ok && exitError.ExitCode() == 1 {
				continue
			}
			log.Printf("Error executing grep on %s: %v\nOutput: %s", logFile, err, string(output))
			continue
		}

		// Split grep output into individual lines and add to the results slice.
		lines := strings.Split(string(output), "\n")
		for _, line := range lines {
			if line != "" {
				allMatchingLines = append(allMatchingLines, line)
			}
		}
	}

	// Set the response lines to the accumulated matching lines to be sent back to the client.
	res.Lines = allMatchingLines
	return nil
}


/*
func main(): This function sets up the RPC server, registers the GrepRPCService with the RPC server, and starts
listening for incoming connections on port 60000.
*/
func main() {
	serve_ := rpc.NewServer()
	serverSetupErr := serve_.Register(&GrepRPCService{})
	if serverSetupErr != nil {
		log.Fatalf("Error registering RPC service: %v", serverSetupErr)
	}
	listen_, listenErr := net.Listen("tcp", ":60000")
	if listenErr != nil {
		log.Fatalf("Error starting listener: %v", listenErr)
	}
	defer listen_.Close() // Ensures the listener is closed when main terminates.
	log.Println("Server is listening on port 60000...")
	serve_.Accept(listen_) // Starts infinite loop to wait for incoming connections and serves requests.
}
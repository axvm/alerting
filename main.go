package main

import (
	"os"

	"alertengine/cmd"
)

func main() {
	os.Exit(cmd.Execute())
}

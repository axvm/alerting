package cmd

import (
	"github.com/spf13/cobra"
)

// The daily run mode starts, logs that it has nothing to do yet, and waits
// for shutdown. It exists so the process layout and docker compose are
// final; it gets its own file once its worker is written.
func newDailyCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "daily",
		Short: "Refresh daily candles and fundamentals over REST (not implemented yet)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, log, err := setup("daily")
			if err != nil {
				return err
			}
			log.Warn("run mode is not implemented yet, idling until shutdown")
			<-cmd.Context().Done()
			return nil
		},
	}
}

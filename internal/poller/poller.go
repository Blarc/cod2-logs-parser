package poller

import (
	"cod2-statistics/internal/config"
	"cod2-statistics/internal/loki"
	"cod2-statistics/internal/matcher"
	"cod2-statistics/internal/model"
	"cod2-statistics/internal/parser"
	"cod2-statistics/internal/store"
	"cod2-statistics/internal/victorialogs"
	"context"
	"fmt"
	"log"
	"strings"
	"time"
)

type Poller struct {
	cfg   *config.Config
	store *store.Store
}

func New(cfg *config.Config, st *store.Store) *Poller {
	return &Poller{cfg: cfg, store: st}
}

func (p *Poller) Run(ctx context.Context) {
	if err := p.pollOnce(ctx); err != nil {
		log.Printf("poll error: %v", err)
	}

	ticker := time.NewTicker(p.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := p.pollOnce(ctx); err != nil {
				log.Printf("poll error: %v", err)
			}
		}
	}
}

func (p *Poller) pollOnce(ctx context.Context) error {
	useVictoriaLogs := p.cfg.VictoriaLogsURL != "" || p.cfg.VictoriaLogsQuery != ""
	if (!useVictoriaLogs && (p.cfg.LokiURL == "" || p.cfg.LokiQuery == "")) ||
		(useVictoriaLogs && (p.cfg.VictoriaLogsURL == "" || p.cfg.VictoriaLogsQuery == "")) {
		err := fmt.Errorf("a complete Loki (LOKI_URL and LOKI_QUERY) or VictoriaLogs (VICTORIA_LOGS_URL and VICTORIA_LOGS_QUERY) configuration is required")
		_ = p.store.SetLastPollError(err.Error())
		return err
	}

	status, err := p.store.GetPollStatus()
	if err != nil {
		return fmt.Errorf("get poll status: %w", err)
	}

	var startTime time.Time
	if status.LastPollTime != nil {
		startTime = status.LastPollTime.Add(-p.cfg.LokiPollOverlap)
	} else {
		startTime = time.Now().Add(-p.cfg.LokiInitialLookback)
	}
	queryEnd := time.Now().UTC()

	var rls []*model.RawLine
	var rawLineCount int
	if useVictoriaLogs {
		victoriaLogsCfg := victorialogs.Config{
			URL:      p.cfg.VictoriaLogsURL,
			Query:    p.cfg.VictoriaLogsQuery,
			Username: p.cfg.VictoriaLogsUsername,
			Password: p.cfg.VictoriaLogsPassword,
			Start:    startTime.UTC().Format(time.RFC3339Nano),
			End:      queryEnd.Format(time.RFC3339Nano),
		}
		rawLines, err := victorialogs.FetchLines(ctx, victoriaLogsCfg)
		if err != nil {
			_ = p.store.SetLastPollError(err.Error())
			return fmt.Errorf("fetch from victoria logs: %w", err)
		}
		rawLineCount = len(rawLines)
		for _, entry := range rawLines {
			if rl, ok := parser.ParseVictoriaLogsEntry(entry); ok {
				rls = append(rls, rl)
			}
		}
	} else {
		lokiCfg := loki.Config{
			URL:      p.cfg.LokiURL,
			Query:    p.cfg.LokiQuery,
			Username: p.cfg.LokiUsername,
			Password: p.cfg.LokiPassword,
			Start:    startTime.UTC().Format(time.RFC3339Nano),
			End:      queryEnd.Format(time.RFC3339Nano),
		}
		rawLines, err := loki.FetchLines(ctx, lokiCfg)
		if err != nil {
			// VictoriaLogs does not expose Loki's query_range path. If an
			// existing LOKI_* configuration points at VictoriaLogs, retry the
			// same query against its native API for a backwards-compatible
			// migration path.
			if strings.Contains(err.Error(), `unsupported path requested: "/loki/api/v1/query_range"`) {
				victoriaLogsCfg := victorialogs.Config{
					URL:      p.cfg.LokiURL,
					Query:    p.cfg.LokiQuery,
					Username: p.cfg.LokiUsername,
					Password: p.cfg.LokiPassword,
					Start:    startTime.UTC().Format(time.RFC3339Nano),
					End:      queryEnd.Format(time.RFC3339Nano),
				}
				victoriaLines, victoriaErr := victorialogs.FetchLines(ctx, victoriaLogsCfg)
				if victoriaErr == nil {
					rawLineCount = len(victoriaLines)
					for _, entry := range victoriaLines {
						if rl, ok := parser.ParseVictoriaLogsEntry(entry); ok {
							rls = append(rls, rl)
						}
					}
				} else {
					_ = p.store.SetLastPollError(victoriaErr.Error())
					return fmt.Errorf("fetch from victoria logs: %w", victoriaErr)
				}
			} else {
				_ = p.store.SetLastPollError(err.Error())
				return fmt.Errorf("fetch from loki: %w", err)
			}
		}
		if err == nil {
			rawLineCount = len(rawLines)
			for _, entry := range rawLines {
				if rl, ok := parser.ParseLokiEntry(entry); ok {
					rls = append(rls, rl)
				}
			}
		}
	}

	var cont *matcher.Continuation
	openMatch, err := p.store.GetOpenMatch()
	if err != nil {
		_ = p.store.SetLastPollError(err.Error())
		return fmt.Errorf("get open match: %w", err)
	}
	if openMatch != nil {
		cont = &matcher.Continuation{
			MatchID:   openMatch.MatchID,
			MapName:   openMatch.MapName,
			GameType:  openMatch.GameType,
			StartedAt: openMatch.StartedAt,
		}
	}

	matches, nextCont, err := matcher.ProcessLinesWithState(rls, cont)
	if err != nil {
		_ = p.store.SetLastPollError(err.Error())
		return fmt.Errorf("process lines: %w", err)
	}

	for _, m := range matches {
		if err := p.store.SaveMatch(m); err != nil {
			_ = p.store.SetLastPollError(err.Error())
			return fmt.Errorf("save match %s: %w", m.ID[:8], err)
		}
	}

	var nextOpen *store.OpenMatch
	if nextCont != nil {
		nextOpen = &store.OpenMatch{
			MatchID:   nextCont.MatchID,
			MapName:   nextCont.MapName,
			GameType:  nextCont.GameType,
			StartedAt: nextCont.StartedAt,
		}
	}
	if err := p.store.SetOpenMatch(nextOpen); err != nil {
		_ = p.store.SetLastPollError(err.Error())
		return fmt.Errorf("set open match state: %w", err)
	}

	if err := p.store.SetLastPollNS(queryEnd.UnixNano()); err != nil {
		return fmt.Errorf("set last poll ns: %w", err)
	}
	if err := p.store.IncrementPollCount(); err != nil {
		return fmt.Errorf("increment poll count: %w", err)
	}
	_ = p.store.SetLastPollError("")

	log.Printf("poll complete: %d lines → %d matches", rawLineCount, len(matches))
	return nil
}

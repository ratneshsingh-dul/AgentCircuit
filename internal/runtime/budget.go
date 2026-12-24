package runtime

import (
	"encoding/json"
	"errors"
)

// ModelBudget identifies the reservation for one fenced model invocation.
type ModelBudget struct {
	Step    int   `json:"step"`
	Attempt int64 `json:"attempt"`
	Micros  int64 `json:"micros"`
}

func (s *State) applyBudgetEvent(event Event) error {
	var entry ModelBudget
	if err := json.Unmarshal(event.Payload, &entry); err != nil {
		return err
	}
	if entry.Step != event.Step || entry.Attempt < 1 || entry.Micros < 0 || s.Mode != "MANAGED" || s.Pending != nil && event.Kind != BudgetSettled {
		return errors.New("invalid model budget event")
	}
	if s.Status != "READY" && s.Status != "RUNNING" {
		return errors.New("model budget event outside a runnable state")
	}
	switch event.Kind {
	case BudgetReserved:
		if event.Step != s.NextStep || s.ModelBudget != nil || entry.Micros > s.BudgetMicros-s.SpentMicros {
			return errors.New("invalid model budget reservation")
		}
		switch s.Workflow {
		case InvoiceWorkflow:
			if entry.Micros != FixtureModelCharge {
				return errors.New("wrong scripted model allowance")
			}
		case LocalInvoiceWorkflow:
			if event.Step != 2 || entry.Micros != 0 {
				return errors.New("wrong local inference allowance")
			}
		default:
			return errors.New("unsupported workflow budget")
		}
		s.ModelBudget = &entry
	case BudgetSettled, BudgetReleased:
		step := s.NextStep
		if event.Kind == BudgetSettled {
			step--
		}
		if s.ModelBudget == nil || *s.ModelBudget != entry || event.Step != step {
			return errors.New("budget outcome does not match the active reservation")
		}
		s.ModelBudget = nil
	}
	return nil
}

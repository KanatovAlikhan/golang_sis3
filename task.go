package main

import (
	"context"
	"errors"
	"fmt"
	"math"
)

type Status string

const (
	Pending    Status = "Pending"
	Queued     Status = "Queued"
	Processing Status = "Processing"
	Completed  Status = "Completed"
	Failed     Status = "Failed"
)

var (
	ErrInvalidInput      = errors.New("invalid task input")
	ErrTaskNotFound      = errors.New("task not found")
	ErrInvalidTransition = errors.New("invalid task state transition")
)

type Statistics struct {
	Count   int     `json:"count"`
	Min     float64 `json:"min"`
	Max     float64 `json:"max"`
	Sum     float64 `json:"sum"`
	Average float64 `json:"average"`
}

type Task struct {
	ID      int         `json:"id"`
	Numbers []float64   `json:"numbers"`
	Status  Status      `json:"status"`
	Result  *Statistics `json:"result,omitempty"`
	Error   string      `json:"error,omitempty"`
}

func cloneTask(task Task) Task {
	task.Numbers = append([]float64(nil), task.Numbers...)
	if task.Result != nil {
		resultCopy := *task.Result
		task.Result = &resultCopy
	}
	return task
}

func validateNumbers(numbers []float64) error {
	return validateNumbersContext(context.Background(), numbers)
}

func validateNumbersContext(ctx context.Context, numbers []float64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(numbers) == 0 {
		return fmt.Errorf("%w: enter at least one number", ErrInvalidInput)
	}
	for _, number := range numbers {
		if err := ctx.Err(); err != nil {
			return err
		}
		if math.IsNaN(number) || math.IsInf(number, 0) {
			return fmt.Errorf("%w: NaN and infinity are not allowed", ErrInvalidInput)
		}
	}
	return nil
}

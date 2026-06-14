package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type Job struct {
	ID  int
	URL string
}

type Result struct {
	Job         Job
	Status      string
	Duration    time.Duration
	ProcessedAt time.Time
}

func mockHTTPRequest(url string) time.Duration {
	delay := time.Duration(rand.Intn(450)+50) * time.Millisecond
	time.Sleep(delay)
	return delay
}

func worker(id int, jobs <-chan Job, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()

	for job := range jobs {
		fmt.Printf("[Воркер %d] Начало обработки: %s (задание #%d)\n", id, job.URL, job.ID)

		start := time.Now()
		duration := mockHTTPRequest(job.URL)
		elapsed := time.Since(start)

		result := Result{
			Job:         job,
			Status:      "обработан",
			Duration:    elapsed,
			ProcessedAt: time.Now(),
		}

		fmt.Printf("[Воркер %d] Завершена обработка: %s (задание #%d) - время: %v\n",
			id, job.URL, job.ID, elapsed, duration)

		results <- result
	}
}

func fanOut(jobs []Job, numWorkers int) (chan Job, chan Result) {
	jobsChan := make(chan Job, len(jobs))
	resultsChan := make(chan Result, len(jobs))

	var wg sync.WaitGroup

	wg.Add(numWorkers)
	for i := 1; i <= numWorkers; i++ {
		go worker(i, jobsChan, resultsChan, &wg)
	}

	go func() {
		for _, job := range jobs {
			jobsChan <- job
		}
		close(jobsChan)
	}()

	go func() {
		wg.Wait()
		close(resultsChan)
	}()

	return jobsChan, resultsChan
}

func fanIn(resultsChan <-chan Result) []Result {
	var allResults []Result

	for result := range resultsChan {
		allResults = append(allResults, result)
	}

	return allResults
}

func main() {
	rand.Seed(time.Now().UnixNano())

	urls := []string{
		"https://nethology.com/api/users",
		"https://nethology.com/api/products",
		"https://nethology.com/api/orders",
		"https://nethology.com/api/reports",
	}

	// Создаем задания
	var jobs []Job
	for i, url := range urls {
		jobs = append(jobs, Job{
			ID:  i + 1,
			URL: url,
		})
	}

	numWorkers := 5
	_, resultsChan := fanOut(jobs, numWorkers)
	allResults := fanIn(resultsChan)

	var totalDuration time.Duration
	successCount := 0

	for _, res := range allResults {
		totalDuration += res.Duration
		successCount++
		fmt.Printf("%-4d | %-45s | %-12v | %s\n",
			res.Job.ID,
			res.Job.URL,
			res.Duration,
			res.ProcessedAt.Format("15:04:05.000"))
	}

	fmt.Println()
	fmt.Printf("Всего заданий:           %d\n", len(jobs))
	fmt.Printf("Успешно обработано:      %d\n", successCount)
	fmt.Printf("Использовано воркеров:   %d\n", numWorkers)
}

package main

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/sim"
)

// runSimulate implements:
//
//	dedup simulate [--config default|chaos|stalls|tight|meta|meta-chaos|meta-stalls|meta-outage] [--seeds N] [--start S]
//	               [--mutant NAME] [--keep-going] [--seed S [--trace]]
func runSimulate(args []string) error {
	seeds, start := 1000, int64(1)
	var single int64
	hasSingle, trace, keepGoing := false, false, false
	cfgName, mutName := "chaos", ""
	cfgSet := false

	value := func(i *int) (string, error) {
		if *i+1 >= len(args) {
			return "", fmt.Errorf("%s needs a value", args[*i])
		}
		*i++
		return args[*i], nil
	}
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--seeds":
			v, err := value(&i)
			if err != nil {
				return err
			}
			n, err := strconv.Atoi(v)
			if err != nil || n <= 0 {
				return fmt.Errorf("bad --seeds %q", v)
			}
			seeds = n
		case "--start":
			v, err := value(&i)
			if err != nil {
				return err
			}
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return fmt.Errorf("bad --start %q", v)
			}
			start = n
		case "--seed":
			v, err := value(&i)
			if err != nil {
				return err
			}
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return fmt.Errorf("bad --seed %q", v)
			}
			single, hasSingle = n, true
		case "--config":
			v, err := value(&i)
			if err != nil {
				return err
			}
			cfgName = v
			cfgSet = true
		case "--mutant":
			v, err := value(&i)
			if err != nil {
				return err
			}
			mutName = v
		case "--trace":
			trace = true
		case "--keep-going":
			keepGoing = true
		default:
			return fmt.Errorf("unknown option %q\n%s", args[i], usage)
		}
	}

	var mut sim.Mutant
	var metaMut sim.MetaMutant
	if mutName != "" {
		m, err := sim.ParseMutant(mutName)
		if err == nil {
			mut = m
			if !cfgSet {
				cfgName = m.ConfigName() // a planted bug in the stall protection needs the stall configuration
			}
		} else {
			mm, merr := sim.ParseMetaMutant(mutName)
			if merr != nil {
				return fmt.Errorf("%v; or, for the metadata group: %v", err, merr)
			}
			metaMut = mm
			if !cfgSet {
				cfgName = mm.ConfigName()
			}
		}
	}
	cfg, err := sim.ConfigByName(cfgName)
	if err != nil {
		return err
	}
	cfg.Mutant = mut
	cfg.MetaMutant = metaMut

	if hasSingle {
		res := sim.Run(single, cfg, sim.Options{KeepTrace: trace})
		for _, l := range res.Trace {
			fmt.Println(l)
		}
		fmt.Printf("seed %d: %d steps, digest %s\n%+v\n", single, res.Steps, res.Digest, res.Stats)
		return res.Err
	}

	began := time.Now()
	var total sim.Stats
	steps, ran, violations := 0, 0, 0
	byInv := map[string]int{}
	var firstSeeds []int64
	var firstErr error
	for seed := start; seed < start+int64(seeds); seed++ {
		res := sim.Run(seed, cfg, sim.Options{})
		ran++
		steps += res.Steps
		total.Add(res.Stats)
		if res.Err == nil {
			continue
		}
		violations++
		inv := "other"
		var v *sim.Violation
		if errors.As(res.Err, &v) {
			inv = v.Inv
		}
		byInv[inv]++
		if firstErr == nil {
			firstErr = res.Err
		}
		if len(firstSeeds) < 10 {
			firstSeeds = append(firstSeeds, seed)
		}
		if !keepGoing {
			break
		}
	}
	elapsed := time.Since(began)

	fmt.Printf("config:      %s", cfgName)
	if mutName != "" {
		fmt.Printf(" with the planted bug %q", mutName)
	}
	fmt.Println()
	fmt.Printf("seeds run:   %d (from %d)\n", ran, start)
	fmt.Printf("steps:       %d\n", steps)
	fmt.Printf("elapsed:     %s (%.1f seeds/s)\n", elapsed.Round(time.Millisecond), float64(ran)/elapsed.Seconds())
	fmt.Printf("activity:    %+v\n", total)
	fmt.Printf("violations:  %d\n", violations)
	var invs []string
	for inv := range byInv {
		invs = append(invs, inv)
	}
	sort.Strings(invs)
	for _, inv := range invs {
		fmt.Printf("  %-8s %d seeds\n", inv, byInv[inv])
	}
	if firstErr != nil {
		fmt.Printf("first failure: %v\n", firstErr)
		fmt.Printf("failing seeds: %v\n", firstSeeds)
		replay := fmt.Sprintf("dedup simulate --config %s", cfgName)
		if mutName != "" {
			replay += " --mutant " + mutName
		}
		fmt.Printf("replay: %s --seed %d --trace\n", replay, firstSeeds[0])
	}

	if mutName != "" {
		if violations == 0 {
			return fmt.Errorf("the planted bug %q was not caught in %d seeds", mutName, ran)
		}
		fmt.Printf("the planted bug %q was caught\n", mutName)
		return nil
	}
	if violations > 0 {
		return fmt.Errorf("%d seeds violated an invariant", violations)
	}
	return nil
}

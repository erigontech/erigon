// Copyright 2020 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package rpc

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/erigontech/erigon/diagnostics/metrics"
)

var (
	rpcMetricsLabels   = map[bool]map[string]string{}
	rpcRequestGauge    = metrics.GetOrCreateCounter("rpc_total")
	failedReqeustGauge = metrics.GetOrCreateCounter("rpc_failure")
	// A streamed response the client did not receive in full. Batch and
	// non-streaming replies never touch the stream, so they are not counted.
	undeliveredGauge = metrics.GetOrCreateCounter("rpc_undelivered_total")
	ingressRejected  = metrics.GetOrCreateCounter("rpc_ingress_rejected_total")
	// WS and IPC answers to single calls that outgrew the stream's buffer, each counted once by where it ended
	// up: all of it in a spool file; part in a file and the rest in memory, because the room ran out or a write
	// failed; all in memory because the spool had no room or the Go runtime no memory left for it; all in memory
	// because the disk or the dir could not take a file.
	spoolFile    = metrics.GetOrCreateCounter(`rpc_spool_answers_total{result="file"}`)
	spoolPartial = metrics.GetOrCreateCounter(`rpc_spool_answers_total{result="partial"}`)
	spoolNoRoom  = metrics.GetOrCreateCounter(`rpc_spool_answers_total{result="no_room"}`)
	spoolNoDisk  = metrics.GetOrCreateCounter(`rpc_spool_answers_total{result="no_disk"}`)
)

// PreAllocateRPCMetricLabels pre-allocates labels for all rpc methods inside API List
func PreAllocateRPCMetricLabels(apiList []API) {
	methods := getRPCMethodNames(apiList)

	successMap, ok := rpcMetricsLabels[true]
	if !ok {
		successMap = make(map[string]string)
	}

	failureMap, ok := rpcMetricsLabels[false]
	if !ok {
		failureMap = make(map[string]string)
	}

	for _, method := range methods {
		successMap[method] = createRPCMetricsLabel(method, true)
		failureMap[method] = createRPCMetricsLabel(method, false)
	}

	rpcMetricsLabels[true] = successMap
	rpcMetricsLabels[false] = failureMap
}

func getRPCMethodNames(apiList []API) (methods []string) {
	for _, api := range apiList {
		apiType := reflect.TypeOf(api.Service)

		for method := range apiType.Methods() {
			if !servedByIface(api.Iface, method.Name) {
				continue
			}
			rpcMethod := fmt.Sprintf("%s_%s", api.Namespace, pascalToCamel(method.Name))
			methods = append(methods, rpcMethod)
		}
	}

	return
}

func pascalToCamel(input string) string {
	if input == "" || strings.ToLower(input[0:1]) == input[0:1] {
		return input
	}

	return strings.ToLower(input[0:1]) + input[1:]
}

func createRPCMetricsLabel(method string, valid bool) string {
	status := "failure"
	if valid {
		status = "success"
	}

	return fmt.Sprintf(`rpc_duration_seconds{method=%q,success=%q}`, method, status)
}

func newRPCServingTimerMS(method string, valid bool) metrics.Summary {
	label, ok := rpcMetricsLabels[valid][method]
	if !ok {
		label = createRPCMetricsLabel(method, valid)
	}

	return metrics.GetOrCreateSummary(label)
}

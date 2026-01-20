/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.append;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.InnerTableScan;
import org.apache.paimon.table.source.Split;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Scanner for {@link UnawareAppendTableCompactionCoordinator}. */
public class AppendCompactionScanner {

    private final InnerTableScan scan;
    private final boolean streamingMode;

    public AppendCompactionScanner(InnerTableScan scan, boolean streamingMode) {
        this.scan = scan;
        this.streamingMode = streamingMode;
    }

    public Map<BinaryRow, List<DataFileMeta>> scan() {
        List<Split> splits;
        Map<BinaryRow, List<DataFileMeta>> result = new HashMap<>();
        while (!(splits = scan.plan().splits()).isEmpty()) {
            splits.forEach(
                    split -> {
                        DataSplit dataSplit = (DataSplit) split;
                        result.computeIfAbsent(dataSplit.partition(), k -> new ArrayList<>())
                                .addAll(dataSplit.dataFiles());
                    });
            // batch mode, we don't do continuous scanning
            if (!streamingMode) {
                break;
            }
        }
        return result;
    }
}

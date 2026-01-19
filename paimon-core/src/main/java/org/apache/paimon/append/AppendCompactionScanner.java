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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.InnerTableScan;
import org.apache.paimon.table.source.Split;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Scanner for {@link UnawareAppendTableCompactionCoordinator}. */
public class AppendCompactionScanner {

    private final InnerTableScan scan;
    private final boolean streamingMode;

    public AppendCompactionScanner(
            FileStoreTable table, boolean isStreaming, @Nullable Predicate filter) {
        FileStoreTable tableCopy = table.copy(compactScanType());
        if (isStreaming) {
            this.scan = tableCopy.newStreamScan();
        } else {
            this.scan = tableCopy.newScan();
        }
        if (filter != null) {
            this.scan.withFilter(filter);
        }
        this.streamingMode = isStreaming;
    }

    public List<DataSplit> scan() {
        List<Split> splits;
        List<DataSplit> result = new ArrayList<>();
        while (!(splits = scan.plan().splits()).isEmpty()) {
            for (Split split : splits) {
                result.add((DataSplit) split);
            }
            // batch mode, we don't do continuous scanning
            if (!streamingMode) {
                break;
            }
        }
        return result;
    }

    private Map<String, String> compactScanType() {
        Map<String, String> options = new HashMap<>();
        options.put(
                CoreOptions.STREAM_SCAN_MODE.key(),
                CoreOptions.StreamScanMode.COMPACT_APPEND_NO_BUCKET.getValue());
        return options;
    }
}

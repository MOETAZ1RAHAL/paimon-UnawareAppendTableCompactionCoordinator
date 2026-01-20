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

import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.deletionvectors.append.UnawareAppendDeletionFileMaintainer;
import org.apache.paimon.io.DataFileMeta;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/** Coordinator for a single partition. */
public class PartitionCompactCoordinator {

    static final int REMOVE_AGE = 10;
    static final int COMPACT_AGE = 5;

    private final UnawareAppendDeletionFileMaintainer dvIndexFileMaintainer;
    private final BinaryRow partition;
    @VisibleForTesting final HashSet<DataFileMeta> toCompact = new HashSet<>();
    @VisibleForTesting int age = 0;

    public PartitionCompactCoordinator(
            UnawareAppendDeletionFileMaintainer dvIndexFileMaintainer, BinaryRow partition) {
        this.dvIndexFileMaintainer = dvIndexFileMaintainer;
        this.partition = partition;
    }

    public List<UnawareAppendCompactionTask> plan(AppendCompactionPlanner planner) {
        List<List<DataFileMeta>> packed = planner.plan(toCompact, dvIndexFileMaintainer);
        if (packed.isEmpty()) {
            // non-packed, we need to grow up age, and check whether to compact once
            if (++age > COMPACT_AGE && toCompact.size() > 1) {
                List<DataFileMeta> all = new ArrayList<>(toCompact);
                // empty the restored files, wait to be removed
                toCompact.clear();
                packed = Collections.singletonList(all);
            }
        }

        return packed.stream()
                .map(files -> new UnawareAppendCompactionTask(partition, files))
                .collect(Collectors.toList());
    }

    public BinaryRow partition() {
        return partition;
    }

    public void addFiles(List<DataFileMeta> dataFileMetas) {
        // reset age
        age = 0;
        // add to compact
        toCompact.addAll(dataFileMetas);
    }

    public boolean readyToRemove() {
        return toCompact.isEmpty() || age > REMOVE_AGE;
    }

    @VisibleForTesting
    Set<DataFileMeta> toCompact() {
        return toCompact;
    }
}

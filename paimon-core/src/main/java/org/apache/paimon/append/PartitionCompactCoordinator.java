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

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/** Coordinator for a single partition in {@link UnawareAppendTableCompactionCoordinator}. */
public class PartitionCompactCoordinator {

    protected static final int REMOVE_AGE = 10;
    protected static final int COMPACT_AGE = 5;

    private final BinaryRow partition;
    @Nullable private final UnawareAppendDeletionFileMaintainer dvIndexFileMaintainer;
    private final AppendCompactionPlanner planner;
    private final HashSet<DataFileMeta> toCompact = new HashSet<>();
    int age = 0;

    public PartitionCompactCoordinator(
            BinaryRow partition,
            @Nullable UnawareAppendDeletionFileMaintainer dvIndexFileMaintainer,
            AppendCompactionPlanner planner) {
        this.partition = partition;
        this.dvIndexFileMaintainer = dvIndexFileMaintainer;
        this.planner = planner;
    }

    public List<UnawareAppendCompactionTask> plan() {
        return pickCompact();
    }

    public BinaryRow partition() {
        return partition;
    }

    private List<UnawareAppendCompactionTask> pickCompact() {
        List<List<DataFileMeta>> waitCompact = agePack();
        return waitCompact.stream()
                .map(files -> new UnawareAppendCompactionTask(partition, files))
                .collect(Collectors.toList());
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

    private List<List<DataFileMeta>> agePack() {
        List<List<DataFileMeta>> packed;
        if (dvIndexFileMaintainer == null) {
            packed = planner.pack(toCompact);
        } else {
            packed = planner.packInDeletionVectorVMode(toCompact, dvIndexFileMaintainer);
        }
        if (packed.isEmpty()) {
            // non-packed, we need to grow up age, and check whether to compact once
            if (++age > COMPACT_AGE && toCompact.size() > 1) {
                List<DataFileMeta> all = new ArrayList<>(toCompact);
                // empty the restored files, wait to be removed
                toCompact.clear();
                packed = Collections.singletonList(all);
            }
        }

        return packed;
    }

    @VisibleForTesting
    Set<DataFileMeta> getToCompact() {
        return toCompact;
    }
}

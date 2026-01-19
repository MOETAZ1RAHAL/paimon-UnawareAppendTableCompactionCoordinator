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

import org.apache.paimon.deletionvectors.append.UnawareAppendDeletionFileMaintainer;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Planner for {@link UnawareAppendTableCompactionCoordinator}. */
public class AppendCompactionPlanner {

    private final long targetFileSize;
    private final int minFileNum;
    private final int maxFileNum;

    public AppendCompactionPlanner(long targetFileSize, int minFileNum, int maxFileNum) {
        this.targetFileSize = targetFileSize;
        this.minFileNum = minFileNum;
        this.maxFileNum = maxFileNum;
    }

    public List<List<DataFileMeta>> pack(Set<DataFileMeta> toCompact) {
        // we compact smaller files first
        // step 1, sort files by file size, pick the smaller first
        ArrayList<DataFileMeta> files = new ArrayList<>(toCompact);
        files.sort(Comparator.comparingLong(DataFileMeta::fileSize));

        // step 2, when files picked size greater than targetFileSize(meanwhile file num greater
        // than minFileNum) or file numbers bigger than maxFileNum, we pack it to a compaction
        // task
        List<List<DataFileMeta>> result = new ArrayList<>();
        FileBin fileBin = new FileBin();
        for (DataFileMeta fileMeta : files) {
            fileBin.addFile(fileMeta);
            if (fileBin.binReady()) {
                result.add(new ArrayList<>(fileBin.bin));
                // remove it from coordinator memory, won't join in compaction again
                fileBin.reset(toCompact);
            }
        }
        return result;
    }

    public List<List<DataFileMeta>> packInDeletionVectorVMode(
            Set<DataFileMeta> toCompact,
            UnawareAppendDeletionFileMaintainer dvIndexFileMaintainer) {
        // we group the data files by their related index files.
        Map<IndexFileMeta, List<DataFileMeta>> filesWithDV = new HashMap<>();
        Set<DataFileMeta> rest = new HashSet<>();
        for (DataFileMeta dataFile : toCompact) {
            IndexFileMeta indexFile = dvIndexFileMaintainer.getIndexFile(dataFile.fileName());
            if (indexFile == null) {
                rest.add(dataFile);
            } else {
                filesWithDV.computeIfAbsent(indexFile, f -> new ArrayList<>()).add(dataFile);
            }
        }

        List<List<DataFileMeta>> result = new ArrayList<>(filesWithDV.values());
        // For files with DV, they should be removed from toCompact
        for (List<DataFileMeta> files : filesWithDV.values()) {
            files.forEach(toCompact::remove);
        }

        if (rest.size() > 1) {
            // we compact smaller files first
            // step 1, sort files by file size, pick the smaller first
            ArrayList<DataFileMeta> files = new ArrayList<>(rest);
            files.sort(Comparator.comparingLong(DataFileMeta::fileSize));

            // step 2, when files picked size greater than targetFileSize(meanwhile file num greater
            // than minFileNum) or file numbers bigger than maxFileNum, we pack it to a compaction
            // task
            FileBin fileBin = new FileBin();
            for (DataFileMeta fileMeta : files) {
                fileBin.addFile(fileMeta);
                if (fileBin.binReady()) {
                    result.add(new ArrayList<>(fileBin.bin));
                    // remove it from coordinator memory, won't join in compaction again
                    fileBin.reset(toCompact);
                }
            }
        }
        return result;
    }

    private class FileBin {
        List<DataFileMeta> bin = new ArrayList<>();
        long totalFileSize = 0;
        int fileNum = 0;

        public void reset(Set<DataFileMeta> toCompact) {
            bin.forEach(toCompact::remove);
            bin.clear();
            totalFileSize = 0;
            fileNum = 0;
        }

        public void addFile(DataFileMeta file) {
            totalFileSize += file.fileSize();
            fileNum++;
            bin.add(file);
        }

        public boolean binReady() {
            return (totalFileSize >= targetFileSize && fileNum >= minFileNum)
                    || fileNum >= maxFileNum;
        }
    }
}

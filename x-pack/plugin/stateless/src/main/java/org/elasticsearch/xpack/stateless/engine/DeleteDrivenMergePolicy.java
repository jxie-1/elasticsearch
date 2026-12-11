/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.engine;

import org.apache.lucene.index.FilterMergePolicy;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.MergeTrigger;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * POC: wraps a merge policy and, on top of whatever it proposes, proposes one merge of the oldest contiguous run of segments that have a
 * high ratio of deleted docs (e.g. the ones masked by a split). Needed because {@code LogByteSizeMergePolicy} has no delete-driven trigger
 * and only merges once {@code merge_factor} segments accumulate.
 * <p>
 * Kept deliberately simple: a fixed delete-ratio threshold, a fixed size cap, and at most one outstanding delete-driven merge at a time.
 */
public class DeleteDrivenMergePolicy extends FilterMergePolicy {

    static final double DELETE_RATIO_THRESHOLD = 0.3;
    static final long MAX_MERGED_BYTES = 20L * 1024 * 1024 * 1024;

    public DeleteDrivenMergePolicy(MergePolicy in) {
        super(in);
    }

    @Override
    public MergeSpecification findMerges(MergeTrigger mergeTrigger, SegmentInfos infos, MergeContext mergeContext) throws IOException {
        MergeSpecification spec = in.findMerges(mergeTrigger, infos, mergeContext);

        // allow only one delete-driven merge at a time, to avoid flooding the shared merge pool
        final Set<SegmentCommitInfo> unavailable = new HashSet<>(mergeContext.getMergingSegments());
        for (SegmentCommitInfo merging : unavailable) {
            if (deleteRatio(merging) >= DELETE_RATIO_THRESHOLD) {
                return spec;
            }
        }
        if (spec != null) {
            for (OneMerge merge : spec.merges) {
                unavailable.addAll(merge.segments);
            }
        }

        // oldest contiguous run of high-delete segments, capped on delete-discounted size
        final List<SegmentCommitInfo> run = new ArrayList<>();
        long runBytes = 0;
        for (SegmentCommitInfo info : infos) {
            final double ratio = deleteRatio(info);
            final long bytes = (long) (info.sizeInBytes() * (1.0 - ratio));
            if (unavailable.contains(info)
                || ratio < DELETE_RATIO_THRESHOLD
                || (run.isEmpty() == false && runBytes + bytes > MAX_MERGED_BYTES)) {
                if (run.isEmpty() == false) {
                    break;
                }
                continue;
            }
            run.add(info);
            runBytes += bytes;
        }

        if (run.isEmpty()) {
            return spec;
        }
        if (spec == null) {
            spec = new MergeSpecification();
        }
        spec.add(new OneMerge(run));
        return spec;
    }

    /** Hard deletes only: the split masks are hard deletes, and soft deletes are retained history that a merge may not reclaim. */
    private static double deleteRatio(SegmentCommitInfo info) {
        final int maxDoc = info.info.maxDoc();
        return maxDoc == 0 ? 0.0 : (double) info.getDelCount() / maxDoc;
    }
}

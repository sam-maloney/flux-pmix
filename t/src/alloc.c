/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
 \************************************************************/

/* alloc.c - call PMIx_Allocation_request()
 */

#include <stdio.h>
#include <stdlib.h>
#include "pmix.h"
#include "log.h"

int main(int argc, char *argv[]){
    int rc;
    size_t nresults;
    pmix_proc_t myproc;
    pmix_info_t *info, *results;
    pmix_status_t event_code = PMIX_EXTERNAL_ERR_BASE - 1;

    if (PMIX_SUCCESS != (rc = PMIx_Init(&myproc, NULL, 0))){
        fprintf(stderr, "Error in PMIx_Init: %d\n", rc);
        return 1;
    }

    if(myproc.rank == 0){
        uint64_t one = 1;
        PMIX_INFO_CREATE(info, 3);
        PMIX_INFO_LOAD(&info[0], PMIX_ALLOC_REQ_ID, "test", PMIX_STRING);
        PMIX_INFO_LOAD(&info[1], PMIX_ALLOC_NUM_NODES, &one, PMIX_UINT64);
        PMIX_INFO_LOAD(&info[2], PMIX_ALLOC_NUM_CPUS, &one, PMIX_UINT64);
        printf("Client ns %s rank %d sending allocation request to PMIx server\n", myproc.nspace, myproc.rank);
        if (PMIX_SUCCESS
            != (rc = PMIx_Allocation_request(PMIX_ALLOC_NEW, info, 3, &results, &nresults))) {
            fprintf(stderr, "Client ns %s rank %d: PMIx_Allocation_request_nb returned: %d\n",
                    myproc.nspace, myproc.rank, rc);
            PMIX_INFO_FREE(info, 3);
            //return 0;
        }else{
            for(int n = 0; n < nresults; n++){
                if(results[n].value.type == PMIX_STRING){
                    printf("Client recevived allocation result[%d] %s -> %s\n", n, results[n].key, results[n].value.data.string);
                }
            }
        }
        if(0 < nresults){
            PMIX_INFO_FREE(results, nresults);
        }

        PMIX_INFO_FREE(info, 3);

    }
    fprintf(stderr, "Fence start\n");
    fflush(NULL);
    PMIx_Fence(NULL, 0, NULL, 0);
    fprintf(stderr, "Fence end\n");
    fflush(NULL);

    if(myproc.rank == 1){
        PMIX_INFO_CREATE(info, 3);
        fprintf(stderr, "Rank 1\n");
        fflush(NULL);
        PMIX_INFO_LOAD(&info[0], PMIX_ALLOC_ID, "test", PMIX_STRING);
        PMIX_INFO_LOAD(&info[1], PMIX_ALLOC_NODE_LIST, "n2", PMIX_STRING);
         PMIX_INFO_LOAD(&info[2], PMIX_ALLOC_CPU_LIST, "1", PMIX_STRING);
        if ((rc = PMIx_Notify_event (event_code,
                                 &myproc,
                                 PMIX_RANGE_RM,
                                 info,
                                 3,
                                 NULL,
                                 NULL)) != PMIX_SUCCESS)
        log_msg_exit ("PMIx_Notify_event: %s", PMIx_Error_string (rc));
        PMIX_INFO_FREE(info, 3);
    }else{
        sleep(20);
    }

    if (PMIX_SUCCESS != (rc = PMIx_Finalize(NULL, 0))){
        fprintf(stderr, "Error in PMIx_Finalize: %d\n", rc);
        return 1;
    }
    fprintf(stderr, "Done\n");
    fflush(NULL);
    return 0;
}

// vi:ts=4 sw=4 expandtab
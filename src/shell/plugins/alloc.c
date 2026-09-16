/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
\************************************************************/

/* alloc.c - handle alloc callback from openpmix server
 *
 * User calls PMIx_Allocation_request (directive, info, ninfo, results, nresults);
 *
 * This is forwarded to the scheduler.
 */

#if HAVE_CONFIG_H
#include "config.h"
#endif
#include <jansson.h>
#include <assert.h>
#include <flux/core.h>
#include <flux/shell.h>
#include <pmix.h>
#include <pmix_server.h>

#include "codec.h"
#include "interthread.h"

#include "alloc.h"

struct alloc {
    flux_shell_t *shell;
    struct interthread *it;
    int trace_flag;
};

struct alloc_caddy_t {
    pmix_info_t *results;
    size_t nresults;
    pmix_info_cbfunc_t cbfunc;
    void *cbdata;
};

#define REALLOC     0
#define CANCEL      1

#define SUCCESS     0
#define DENY        1
#define CANCELED    2

#define FLUX_ALLOC_PMIX_STATUS(status) \
    ((status) == SUCCESS   ? PMIX_SUCCESS : \
     (status) == CANCELED  ? PMIX_ERR_ALLOC_CANCELED : \
                           PMIX_ERROR)

/* This is for the benefit of server callbacks that don't have
 * a way to be passed a user-supplied opaque pointer.
 */
static struct alloc *global_alloc_ctx;


/* recives RELEASE response from shell. 
 * Update PMIx nspace
 */
static void alloc_release_cb (flux_future_t *f, void *arg)
{
    int status;

    shell_debug("received release response from shell");

    /* TODO: DO whatever is necessary for LEVEL 'pmix_plugin' before 
     * forwarding response to pmix_server W
    */
    if (flux_rpc_get_unpack (f, "{s:i}", "type", &status) < 0){
        shell_warn ("pmix-alloc request: %s", future_strerror (f, errno));
    }

    shell_debug("forwarded release response to client");
}


/* Receives RELEASE event from pmix_server thread.
 * Convert and forward RELEASE event to shell.
 */
static void release_shell_cb (const flux_msg_t *msg, void *arg)
{
    char *alloc_id = NULL;
    json_t *R = NULL;
    flux_future_t *f;

    shell_debug("handling release event");

    if(0 > flux_msg_unpack (msg,
                         "{s:s s:O}",
                         "alloc_id", &alloc_id,
                         "resources", &R)){
        shell_warn ("error unpacking interthread alloc_upcall message");
        return;
    }

    /* Send alloc request to rank 0 of shell.
     * Response will be delivered to 
     */
    
    if (!(f = flux_shell_rpc_pack (global_alloc_ctx->shell,
                            "release",
                            0,
                            0,
                            "{s:s s:O}",
                            "alloc_id", alloc_id,
                            "resources", R))
        || flux_future_then (f,
                             -1,
                             alloc_release_cb,
                             NULL) < 0) {
        flux_future_destroy (f);
        shell_warn ("error sending release request");
        return;
    }

    shell_debug("forwarded release event to shell");
}

pmix_status_t flux_pmix_release(char * alloc_id, json_t *R){
    pmix_status_t rc = PMIX_SUCCESS;
    struct alloc *alloc = global_alloc_ctx;
    assert(R != NULL);
    assert(json_is_object(R));
    if(interthread_send_pack (alloc->it,
                                  "alloc_release",
                                  "{s:s s:O}",
                                  "alloc_id", alloc_id,
                                  "resources", R) < 0) {
        fprintf (stderr, "error sending alloc_upcall interthread message %s\n", strerror(errno));
        rc = PMIX_ERROR;
    }
    return rc;
}

void pmix_release_cbfunc (void *data){
    struct alloc_caddy_t *alloc_caddy = (struct alloc_caddy_t *) data;
    if(0 < alloc_caddy->nresults) {
        PMIX_INFO_FREE(alloc_caddy->results, alloc_caddy->nresults);
    }
    free(alloc_caddy);
}


/* PMIx flux conversion */
flux_future_t * flux_convert_pmix_alloc(pmix_alloc_directive_t directive, const char *nspace, pmix_info_t *info, size_t ninfo){
    int flux_directive;
    uint64_t num_nodes = 1;
    uint64_t num_cpus = 1;
    char spec_key[16];
    char *ref_id = NULL;

    json_t *jobspec;
    json_t *resources;
    json_t *node;
    json_t *slot;
    json_t *core;
    json_t *tasks;
    json_t *task;
    json_t *command;
    json_t *count;

    flux_future_t *f;


    /* Convert the directive */
    if(directive == PMIX_ALLOC_REQ_CANCEL){
        flux_directive = CANCEL;
    }else if(directive == PMIX_ALLOC_EXTEND || directive == PMIX_ALLOC_NEW){
        flux_directive = REALLOC;
        strcpy(spec_key, "spec_add");
    }else if(directive == PMIX_ALLOC_RELEASE){
        flux_directive = REALLOC;
        strcpy(spec_key, "spec_sub");
    }else{
        return NULL;
    }

    for(size_t i = 0; i < ninfo; i++){
        if(PMIX_CHECK_KEY(&info[i], PMIX_ALLOC_NUM_NODES )){
            num_nodes = info[i].value.data.uint64;
        }else if (PMIX_CHECK_KEY(&info[i], PMIX_ALLOC_NUM_CPUS)){
            num_cpus = info[i].value.data.uint64;
        }else if (PMIX_CHECK_KEY(&info[i], PMIX_ALLOC_REQ_ID)){
            ref_id = strdup(info[i].value.data.string);
        }
    }

    if(!ref_id) ref_id = strdup("dummy_id");

    jobspec = json_object();

    /* version */
    json_object_set_new(jobspec, "version", json_integer(1));

    /* resources */
    resources = json_array();

    node = json_object();
    json_object_set_new(node, "type", json_string("node"));
    json_object_set_new(node, "count", json_integer(num_nodes));

    slot = json_object();
    json_object_set_new(slot, "type", json_string("slot"));
    json_object_set_new(slot, "count", json_integer(1));
    json_object_set_new(slot, "label", json_string("task"));

    core = json_object();
    json_object_set_new(core, "type", json_string("core"));
    json_object_set_new(core, "count", json_integer(num_cpus));

    json_t *slot_with = json_array();
    json_array_append_new(slot_with, core);
    json_object_set_new(slot, "with", slot_with);

    json_t *node_with = json_array();
    json_array_append_new(node_with, slot);
    json_object_set_new(node, "with", node_with);

    json_array_append_new(resources, node);
    json_object_set_new(jobspec, "resources", resources);

    /* attributes */
    json_object_set_new(jobspec, "attributes", json_object());

    /* tasks */
    tasks = json_array();

    task = json_object();

    command = json_array();
    json_array_append_new(command, json_string("/bin/true"));
    json_object_set_new(task, "command", command);

    json_object_set_new(task, "slot", json_string("task"));

    count = json_object();
    json_object_set_new(count, "per_slot", json_integer(1));
    json_object_set_new(task, "count", count);

    json_array_append_new(tasks, task);
    json_object_set_new(jobspec, "tasks", tasks);



    
    f = flux_shell_rpc_pack (global_alloc_ctx->shell,
                             "dyn_alloc_request",
                             0,
                             0,
                             "{s:i s:s s:i s:i s:o}",
                             "target", 0,
                             "alloc_ref_id", ref_id,
                             "resource_ref_id", 1,
                             "directive", flux_directive,
                             spec_key, jobspec);

    free(ref_id);
    json_decref(jobspec);

    return f;
}

/* recives RESPONSE for dynamic allocation request from shell. 
 * forwards RESPONSE to client 
 */
static void alloc_response_cb (flux_future_t *f, void *arg)
{
    struct alloc_caddy_t *alloc_caddy = (struct alloc_caddy_t *) arg;
    int status;

    shell_debug("received allocation response from shell");

    /* TODO: DO whatever is necessary for LEVEL 'pmix_plugin' before 
     * forwarding response to pmix_server W
    */

    
    if (flux_rpc_get_unpack (f, "{s:i}", "type", &status) < 0){
        shell_warn ("pmix-alloc request: %s", future_strerror (f, errno));
    }
    

    alloc_caddy->results = NULL;
    alloc_caddy->nresults = 0;
    if(NULL != alloc_caddy->cbfunc){
        shell_debug("calling back into PMIx server with alloc response");
        alloc_caddy->cbfunc(FLUX_ALLOC_PMIX_STATUS(status),
                            NULL,
                            0,
                            alloc_caddy->cbdata,
                            pmix_release_cbfunc,
                            (void *) alloc_caddy);
    }else{
        pmix_release_cbfunc((void *) alloc_caddy);
    }
    shell_debug("forwarded allocation response to client");
}

/* Receives REQUEST for dynamic allocation from pmix_server thread.
 * Convert and forward REQUEST to shell.
 */
static void alloc_shell_cb (const flux_msg_t *msg, void *arg)
{
    json_t *xcbfunc = NULL;
    json_t *xcbdata = NULL;
    json_t *xdata = NULL;
    pmix_alloc_directive_t directive;
    pmix_info_t *data;
    size_t ndata;
    pmix_info_cbfunc_t cbfunc;
    void *cbdata;
    const char *nspace;
    int rank;

    struct alloc_caddy_t *alloc_caddy;

    shell_debug("handling allocation request");

    if(0 > flux_msg_unpack (msg,
                         "{s:s s:i s:i s:O s:O s:O}",
                         "nspace", &nspace,
                         "rank", &rank,
                         "directive", &directive,
                         "data", &xdata,
                         "cbfunc", &xcbfunc,
                         "cbdata", &xcbdata)
            || 0 > codec_info_array_decode (xdata, &data, &ndata)
            || 0 > codec_pointer_decode (xcbfunc, (void **)&cbfunc)
            || 0 > codec_pointer_decode (xcbdata, &cbdata)){
        shell_warn ("error unpacking interthread alloc_upcall message");
        return;
    }

    /* Send alloc request to rank 0 of shell.
     * Response will be delivered to 
     */
    flux_future_t *f;
    alloc_caddy = malloc(sizeof(struct alloc_caddy_t));
    alloc_caddy->cbfunc = cbfunc;
    alloc_caddy->cbdata = cbdata;


    if (!(f = flux_convert_pmix_alloc(directive, 
                                    nspace, 
                                    data,
                                    ndata))
        || flux_future_then (f,
                             -1,
                             alloc_response_cb,
                             alloc_caddy) < 0) {
        flux_future_destroy (f);
        shell_warn ("error sending pmix-alloc request");
        if (cbfunc)
            cbfunc (PMIX_ERROR, NULL, 0, cbdata, NULL, NULL); // release the calling process
        return;
    }

    shell_debug("forwarded allocation request to shell");
}


/* Recives REQUEST for dynamic allocation request from client.
 * Forwards REQUEST to shell thread
 */
int alloc_server_cb (const pmix_proc_t *client,
                    pmix_alloc_directive_t directive,
                    const pmix_info_t data[], size_t ndata,
                    pmix_info_cbfunc_t cbfunc, void *cbdata)
{
    struct alloc *alloc = global_alloc_ctx;
    json_t *xdata = NULL;
    json_t *xcbfunc = NULL;
    json_t *xcbdata = NULL;
    int rc = PMIX_SUCCESS;

    shell_debug("recived allocation request from %s:%d", client->nspace, client->rank);

    if (!(xdata = codec_info_array_encode (data, ndata))
        || !(xcbfunc = codec_pointer_encode (cbfunc))
        || !(xcbdata = codec_pointer_encode (cbdata))
        || interthread_send_pack (alloc->it,
                                  "alloc_upcall",
                                  "{s:s s:i s:i s:O s:O s:O}",
                                  "nspace", client->nspace,
                                  "rank", client->rank,
                                  "directive", directive,
                                  "data", xdata,
                                  "cbfunc", xcbfunc,
                                  "cbdata", xcbdata) < 0) {
        fprintf (stderr, "error sending alloc_upcall interthread message\n");
        rc = PMIX_ERROR;
    }
    json_decref (xdata);
    json_decref (xcbfunc);
    json_decref (xcbdata);

    shell_debug("shifting thread to handle allocation request");

    return rc;
}

void alloc_destroy (struct alloc *alloc)
{
    if (alloc) {
        int saved_errno = errno;
        free (alloc);
        errno = saved_errno;
        global_alloc_ctx = NULL;
    }
}

struct alloc *alloc_create (flux_shell_t *shell, struct interthread *it)
{
    struct alloc *alloc;


    if (!(alloc = calloc (1, sizeof (*alloc))))
        return NULL;
    alloc->shell = shell;
    alloc->it = it;
    alloc->trace_flag = 1; // stuck on for now
    if (interthread_register (it, "alloc_upcall", alloc_shell_cb, alloc) < 0)
        goto error;
    if (interthread_register (it, "alloc_release", release_shell_cb, alloc) < 0)
        goto error;
    global_alloc_ctx = alloc;
    return alloc;
error:
    alloc_destroy (alloc);
    return NULL;
}
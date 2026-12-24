#include <stdio.h>
#include <stddef.h>
#include <ffi.h>
#include <onnxruntime_c_api.h>
#define POS(f) (offsetof(OrtApi,f)/sizeof(void*))
int main(void) {
    printf("libffi_default_abi=%d cif_bytes=%zu align=%zu ORT_api=%d ptr=%zu\n",
      FFI_DEFAULT_ABI,sizeof(ffi_cif),_Alignof(ffi_cif),ORT_API_VERSION,sizeof(void*));
    printf("slots %zu %zu %zu %zu %zu %zu %zu %zu %zu\n",
      POS(CreateEnv),POS(CreateSession),POS(Run),POS(CreateSessionOptions),POS(DisableMemPattern),
      POS(DisableCpuMemArena),POS(SetSessionGraphOptimizationLevel),POS(SetIntraOpNumThreads),POS(ReleaseSession));
    ffi_cif a;
    return ffi_prep_cif(&a, FFI_DEFAULT_ABI,0,&ffi_type_pointer,NULL);
}

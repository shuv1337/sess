#include <onnxruntime_c_api.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <math.h>
static const OrtApi *api;
static void checked(OrtStatus *s) {
  if (s) { fprintf(stderr, "%s\n", api->GetErrorMessage(s)); api->ReleaseStatus(s); exit(1); }
}
int main(int ac,char**av) {
  if(ac<4||ac>258)return 2;
  api=OrtGetApiBase()->GetApi(ORT_API_VERSION);
  OrtEnv *env=0; OrtSessionOptions *opts=0; OrtSession *session=0; OrtMemoryInfo *mem=0;
  checked(api->CreateEnv(ORT_LOGGING_LEVEL_ERROR,"reference",&env));
  checked(api->CreateSessionOptions(&opts));
  checked(api->SetSessionGraphOptimizationLevel(opts,ORT_ENABLE_ALL));
  checked(api->SetIntraOpNumThreads(opts,2));
  checked(api->DisableMemPattern(opts)); checked(api->DisableCpuMemArena(opts));
  checked(api->CreateSession(env,av[1],opts,&session));
  checked(api->CreateCpuMemoryInfo(OrtArenaAllocator,OrtMemTypeDefault,&mem));
  const char *names[3]={"input_ids","attention_mask","token_type_ids"};
  const char *out_name="last_hidden_state"; OrtValue *input[3]={0}, *output=0;
  int64_t buf[3][256]={{0}}, shape[2]={1,ac-2};
  for(int i=0;i<ac-2;i++){buf[0][i]=strtol(av[i+2],0,10);buf[1][i]=1;}
  for(int i=0;i<3;i++)checked(api->CreateTensorWithDataAsOrtValue(mem,buf[i],(ac-2)*sizeof(int64_t),shape,2,
      ONNX_TENSOR_ELEMENT_DATA_TYPE_INT64,&input[i]));
  checked(api->Run(session,0,names,(const OrtValue* const*)input,3,&out_name,1,&output));
  float *activation=0; double pool[384]={0}, norm=0;
  checked(api->GetTensorMutableData(output,(void**)&activation));
  for(int i=0;i<384;i++){for(int seq=0;seq<ac-2;seq++)pool[i]+=activation[seq*384+i];pool[i]/=ac-2;norm+=pool[i]*pool[i];}
  norm=sqrt(norm);for(int i=0;i<384;i++)printf("%.16g\n",pool[i]/norm);
  for(int i=0;i<3;i++)api->ReleaseValue(input[i]);api->ReleaseValue(output);api->ReleaseMemoryInfo(mem);
  api->ReleaseSession(session);api->ReleaseSessionOptions(opts);api->ReleaseEnv(env);
  return 0;
}

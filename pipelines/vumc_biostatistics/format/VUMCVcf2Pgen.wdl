version 1.0

## Copyright Vanderbilt Health, 2026
##
## VUMC VCF to PGEN Conversion Workflow
##
## This workflow converts VCF format genetic data files to PGEN format.
## Developed by VUMC Biostatistics for efficient processing of population genetic data.
## Author: Quanhu Sheng (quanhu.sheng.1@vumc.org)
##
## ### Workflow Purpose:
## VCF files are commonly used for storing genetic variants, but PGEN format offers
## advantages for certain analyses. This workflow handles the conversion process.
##
## ### Workflow Steps:
## 1. **Vcf2Pgen**: Run plink2 to convert the VCF file to PGEN format.
## 2. **CopyFile (Optional)**: Copy the resulting PGEN, PSAM, and PVAR files to the GCP folder, only when target_gcp_folder is provided.
##
## ### Inputs:
## - input_vcf: Input VCF file to be converted
## - input_vcf_index: Index file for the input VCF
## - input_psam: Optional PSAM file with sex information, must contain all sample in input_vcf
## - output_prefix: Prefix for output filenames
## - target_gcp_folder: Optional Google Cloud Storage folder path for copying results.
##
## ### Outputs:
## - output_pgen: Generated PGEN file
## - output_psam: Generated PSAM file
## - output_pvar: Generated PVAR file
## - output_num_samples: Number of samples in the converted data
## - output_num_variants: Number of variants in the converted data
##
## ### Notes:
## - Uses plink2 for the conversion
## - File copy operation to GCP is optional and only executed if a target folder is provided
## - If the original VCF file has chrX, it might be failed without sex information, then input_psam would be required

import "../../../tasks/vumc_biostatistics/Plink2Utils.wdl" as Plink2Utils
import "../../../tasks/vumc_biostatistics/GcpUtils.wdl" as GcpUtils

workflow VUMCVcf2Pgen {
  input {
    File input_vcf
    File input_vcf_index
    File? input_psam

    String output_prefix

    String? target_gcp_folder
  }

  call Plink2Utils.Vcf2Pgen {
    input:
      input_vcf = input_vcf,
      input_vcf_index = input_vcf_index,
      input_psam = input_psam,
      output_prefix = output_prefix
  }

  if(defined(target_gcp_folder)){
    call GcpUtils.MoveOrCopyFiles as CopyFile {
      input:
        source_file1 = Vcf2Pgen.output_pgen,
        source_file2 = Vcf2Pgen.output_psam,
        source_file3 = Vcf2Pgen.output_pvar,
        is_move_file = false,
        target_gcp_folder = select_first([target_gcp_folder])
    }
  }

  output {
    File output_pgen = select_first([CopyFile.output_file1, Vcf2Pgen.output_pgen])
    File output_psam = select_first([CopyFile.output_file2, Vcf2Pgen.output_psam])
    File output_pvar = select_first([CopyFile.output_file3, Vcf2Pgen.output_pvar])
    Int output_num_samples = Vcf2Pgen.output_num_samples
    Int output_num_variants = Vcf2Pgen.output_num_variants
  }
}

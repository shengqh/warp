version 1.0

## Copyright Vanderbilt Health, 2026
##
## VUMC PLINK1 BED to PGEN Conversion Workflow
##
## This workflow converts PLINK1 BED/BIM/FAM genetic data files to PLINK2 PGEN format.
## Developed by VUMC Biostatistics for population genetics format conversion.
## Author: Quanhu Sheng (quanhu.sheng.1@vumc.org)
##
## ### Workflow Purpose:
## Some downstream tools require PLINK2 PGEN format for association testing. This workflow
## converts PLINK1 BED/BIM/FAM files to PGEN format and optionally copies the results to GCS.
##
## ### Workflow Steps:
## 1. **Plink2BedToPgen**: Uses plink2 to convert BED/BIM/FAM files to PGEN, PSAM, and PVAR files.
##    If `double_id` is false, sample IDs are first rewritten (via `--update-ids`) so that the
##    family ID is kept and the individual ID is taken from the second FAM column.
## 2. **CopyFile (Optional)**: If `target_gcp_folder` is provided, copies the output files to the
##    specified GCS folder.
##
## ### Inputs:
## - input_bed: PLINK1 BED file containing genotype data.
## - input_bim: PLINK1 BIM file containing variant information.
## - input_fam: PLINK1 FAM file containing sample information.
## - output_prefix: Prefix for output filenames.
## - double_id: Whether the FAM IDs are already doubled. Default is false, in which case IDs are
##   rewritten before conversion.
## - plink2_option: Optional additional plink2 command-line parameters.
## - docker: Docker image for plink2. Default is 'shengqh/plink_1.9_2.0:20260526'.
## - target_gcp_folder: Optional GCS folder path to copy output files to after completion.
##
## ### Outputs:
## - output_pgen: Generated PGEN genotype file.
## - output_psam: Generated PSAM sample file.
## - output_pvar: Generated PVAR variant file.

import "../../../tasks/vumc_biostatistics/Plink2Utils.wdl" as Plink2Utils
import "../../../tasks/vumc_biostatistics/GcpUtils.wdl" as GcpUtils

workflow VUMCPlink2BedToPgen {
  input {
    File input_bed
    File input_bim
    File input_fam
    String output_prefix

    Boolean double_id = false
    String? plink2_option
    String? target_gcp_folder

    String docker = "shengqh/plink_1.9_2.0:20260526"
  }

  meta {
    allowNestedInputs: true
  }

  parameter_meta {
    input_bed: "PLINK1 BED file containing genotype data"
    input_bim: "PLINK1 BIM file containing variant information"
    input_fam: "PLINK1 FAM file containing sample information"
    output_prefix: "Prefix for output filenames"
    double_id: "Whether the FAM IDs are already doubled; if false, IDs are rewritten to FID=IID before conversion"
    plink2_option: "Optional additional plink2 command-line parameters"
    docker: "Docker image for plink2. Default is 'shengqh/plink_1.9_2.0:20260526'."
    target_gcp_folder: "Optional GCS folder path to copy output files to after completion"
  }

  call Plink2Utils.Plink2BedToPgen {
    input:
      input_bed = input_bed,
      input_bim = input_bim,
      input_fam = input_fam,
      output_prefix = output_prefix,
      double_id = double_id,
      plink2_option = plink2_option,
      docker = docker
  }

  if (defined(target_gcp_folder)) {
    call GcpUtils.MoveOrCopyThreeFiles as CopyFile {
      input:
        source_file1 = Plink2BedToPgen.output_pgen,
        source_file2 = Plink2BedToPgen.output_psam,
        source_file3 = Plink2BedToPgen.output_pvar,
        is_move_file = false,
        target_gcp_folder = select_first([target_gcp_folder])
    }
  }

  output {
    File output_pgen = select_first([CopyFile.output_file1, Plink2BedToPgen.output_pgen])
    File output_psam = select_first([CopyFile.output_file2, Plink2BedToPgen.output_psam])
    File output_pvar = select_first([CopyFile.output_file3, Plink2BedToPgen.output_pvar])
  }
}

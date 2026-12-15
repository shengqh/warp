version 1.0

## Build GWAS Phenotype Data from ICD Codes
##
## This workflow maps ICD codes to phecodes and builds phecode-based phenotype tables for GWAS.
## Developed by VUMC Biostatistics for GWAS phenotype preparation.
## Author: Quanhu Sheng (quanhu.sheng.1@vumc.org)
##
## ### Workflow Purpose:
## Convert long-format ICD code data into phecode phenotype tables, including a binary
## case/control/exclusion phenotype file that can be used directly as GWAS phenotype input.
##
## ### Workflow Steps:
## 1. **BuildGWASPhenotypeData**: Merge ICD codes with the phecode mapping, generate the long, wide, wide first-age-at-event and binary phenotype files, and calculate their md5 files.
## 2. **CopyFiles (Optional)**: Copy the phenotype files and their md5 files to target_gcp_folder when it is provided.
##
## ### Inputs:
## - file_prefix: Prefix of the output file names.
## - icd_code_file: Long-format ICD code data file (CSV) with GRID, ICD and age_at_event columns.
## - phecode_mapping_file: Phecode mapping file (CSV), either phecodeX 1.1 or phecode 1.2.
##     - https://phewascatalog.org/phewas/_w_2f73a11616c74a7da26d187346fc19f9/data/Phecode_map_v1_2_icd9_icd10cm.csv.zip
##     - https://github.com/PheWAS/PhecodeXVocabulary/raw/refs/heads/main/PhecodeX%20(version%201.1)/phecodeX_unrolled_ICD_CM.csv
## - is_phecode_X: Whether the mapping file is phecodeX; used in the output file names.
## - target_gcp_folder: Optional Google Cloud Storage folder path for copying results.
##
## ### Outputs:
## - phecode_long_file: Long-format GRID, phecode and age_at_event table.
## - phecode_wide_first_age_file: Wide table of the first age at event for each phecode.
## - phecode_wide_file: Wide table of phecode occurrence counts.
## - phecode_binary_file: Tab-delimited binary phenotype file with FID and IID (0=control, NA=single occurrence, 1=two or more occurrences).
## - phecode_long_file_md5, phecode_wide_first_age_file_md5, phecode_wide_file_md5, phecode_binary_file_md5: md5 files of the outputs above.
##
## ### Notes:
## - md5 files are always generated and are copied together with the data files when target_gcp_folder is provided.

import "../../../tasks/vumc_biostatistics/GcpUtils.wdl" as GcpUtils

workflow VUMCBuildGWASPhenotypeData {
  input {
    String file_prefix
    File icd_code_file

    File phecode_mapping_file
    Boolean is_phecode_X

    Int memory_gb = 32
    Int disk_gb = 50
    String docker = "shengqh/hail_gcp:20241120"

    String? target_gcp_folder
  }

  parameter_meta {
    file_prefix: "Prefix of the output file names"
    icd_code_file: "Long-format ICD code data file (CSV)"
    phecode_mapping_file: "Phecode mapping file (CSV), either phecodeX or phecode 1.2"
    is_phecode_X: "Whether the mapping file is phecodeX; used in the output file names"
    memory_gb: "Optional. Memory in GiB for the build task; default is 32"
    disk_gb: "Optional. Disk size in GB for the build task; default is 50"
    docker: "Optional. Docker image used by the build task"
    target_gcp_folder: "Optional. Google Cloud Storage folder path for copying results. If not provided, results are not copied"
  }

  call BuildGWASPhenotypeData {
    input:
      file_prefix = file_prefix,
      icd_code_file = icd_code_file,
      phecode_mapping_file = phecode_mapping_file,
      is_phecode_X = is_phecode_X,
      memory_gb = memory_gb,
      disk_gb = disk_gb,
      docker = docker
  }

  if (defined(target_gcp_folder)) {
    call GcpUtils.MoveOrCopyFiles as CopyFiles {
      input:
        source_file1 = BuildGWASPhenotypeData.phecode_long_file,
        source_file2 = BuildGWASPhenotypeData.phecode_long_file_md5,
        source_file3 = BuildGWASPhenotypeData.phecode_wide_first_age_file,
        source_file4 = BuildGWASPhenotypeData.phecode_wide_first_age_file_md5,
        source_file5 = BuildGWASPhenotypeData.phecode_wide_file,
        source_file6 = BuildGWASPhenotypeData.phecode_wide_file_md5,
        source_file7 = BuildGWASPhenotypeData.phecode_binary_file,
        source_file8 = BuildGWASPhenotypeData.phecode_binary_file_md5,
        is_move_file = false,
        target_gcp_folder = select_first([target_gcp_folder])
    }
  }

  output {
    File phecode_long_file = select_first([CopyFiles.output_file1, BuildGWASPhenotypeData.phecode_long_file])
    File phecode_long_file_md5 = select_first([CopyFiles.output_file2, BuildGWASPhenotypeData.phecode_long_file_md5])
    File phecode_wide_first_age_file = select_first([CopyFiles.output_file3, BuildGWASPhenotypeData.phecode_wide_first_age_file])
    File phecode_wide_first_age_file_md5 = select_first([CopyFiles.output_file4, BuildGWASPhenotypeData.phecode_wide_first_age_file_md5])
    File phecode_wide_file = select_first([CopyFiles.output_file5, BuildGWASPhenotypeData.phecode_wide_file])
    File phecode_wide_file_md5 = select_first([CopyFiles.output_file6, BuildGWASPhenotypeData.phecode_wide_file_md5])
    File phecode_binary_file = select_first([CopyFiles.output_file7, BuildGWASPhenotypeData.phecode_binary_file])
    File phecode_binary_file_md5 = select_first([CopyFiles.output_file8, BuildGWASPhenotypeData.phecode_binary_file_md5])
  }
}

task BuildGWASPhenotypeData {
  input {
    String file_prefix
    File icd_code_file
    File phecode_mapping_file
    Boolean is_phecode_X

    Int memory_gb
    Int disk_gb
    String docker
  }

  String cur_prefix = file_prefix + (if is_phecode_X then ".phecode_X" else ".phecode_12")

  command <<<
set -e

cat <<'CODE' > script.py
import numpy as np
import pandas as pd

file_prefix = "~{cur_prefix}"

icd_codes = pd.read_csv("~{icd_code_file}", dtype={'ICD': str, 'vocabulary_id': str})
phecode_mapping = pd.read_csv("~{phecode_mapping_file}", dtype=str)

if 'Flag' in phecode_mapping.columns:  # phecode 1.2 mapping
    phecode_mapping.rename(columns={"Phecode": "phecode"}, inplace=True)
    phecode_mapping["vocabulary_id"] = phecode_mapping["Flag"].map({
        "9": "ICD9CM",
        "10": "ICD10CM"
    })
    phecode_mapping.drop(columns="Flag", inplace=True)
else: # phecodeX 1.1 mapping
    phecode_mapping.rename(columns={"icd": "ICD"}, inplace=True)

merge_keys = ['ICD', 'vocabulary_id']
for name, df in [('icd_code_file', icd_codes), ('phecode_mapping_file', phecode_mapping)]:
    missing = [c for c in merge_keys if c not in df.columns]
    if missing:
        raise ValueError(f"{name} is missing required columns {missing}; found {list(df.columns)}. "
                         "phecode_mapping_file must be an ICD-to-phecode mapping such as phecodeX_unrolled_ICD_CM.csv.")

merged = icd_codes.merge(phecode_mapping, on=merge_keys, how='inner')

merged[['GRID', 'phecode', 'age_at_event']].to_csv("~{cur_prefix}.long.csv", index=False)

# GRID is kept as the index column so rows can be identified
wide_age = pd.pivot_table(merged, index='GRID', columns='phecode', values='age_at_event', aggfunc='min')
wide_age.to_csv("~{cur_prefix}.wide_first_age_at_event.csv")
del wide_age

wide = pd.pivot_table(merged[['GRID', 'phecode']], index='GRID', columns='phecode', aggfunc='size', fill_value=0)
wide.to_csv("~{cur_prefix}.wide.csv")
del merged

# 0 stays 0, 1 occurrence -> NA, 2+ occurrences -> 1
transformed = wide.where(wide == 0, 1).mask(wide == 1, np.nan)
del wide

transformed = transformed.reset_index().rename_axis(None, axis=1)
transformed.insert(0, 'FID', transformed['GRID'])
transformed.insert(1, 'IID', transformed['GRID'])
transformed = transformed.drop(columns=['GRID'])

pheno_cols = [c for c in transformed.columns if c not in ['FID', 'IID']]
transformed[pheno_cols] = transformed[pheno_cols].astype('Int64')

transformed.to_csv("~{cur_prefix}.binary.txt", index=False, sep="\t", na_rep="NA")
CODE

python3 script.py

md5sum ~{cur_prefix}.long.csv > ~{cur_prefix}.long.csv.md5
md5sum ~{cur_prefix}.wide_first_age_at_event.csv > ~{cur_prefix}.wide_first_age_at_event.csv.md5
md5sum ~{cur_prefix}.wide.csv > ~{cur_prefix}.wide.csv.md5
md5sum ~{cur_prefix}.binary.txt > ~{cur_prefix}.binary.txt.md5
  >>>

  runtime {
    docker: docker
    preemptible: 1
    disks: "local-disk " + disk_gb + " HDD"
    memory: memory_gb + " GiB"
  }

  output {
    File phecode_long_file = "~{cur_prefix}.long.csv"
    File phecode_long_file_md5 = "~{cur_prefix}.long.csv.md5"
    File phecode_wide_first_age_file = "~{cur_prefix}.wide_first_age_at_event.csv"
    File phecode_wide_first_age_file_md5 = "~{cur_prefix}.wide_first_age_at_event.csv.md5"
    File phecode_wide_file = "~{cur_prefix}.wide.csv"
    File phecode_wide_file_md5 = "~{cur_prefix}.wide.csv.md5"
    File phecode_binary_file = "~{cur_prefix}.binary.txt"
    File phecode_binary_file_md5 = "~{cur_prefix}.binary.txt.md5"
  }
}

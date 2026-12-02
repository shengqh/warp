version 1.0

## VUMC Genotype PCA for Multiple Chromosomes Workflow
##
## This workflow calculates genotype principal components (PCs) from per-chromosome PGEN files.
## Developed by VUMC Biostatistics for population genetic analysis.
## Author: Quanhu Sheng (quanhu.sheng.1@vumc.org)
##
## ### Workflow Purpose:
## Genotype PCs are commonly used to adjust for population structure in genetic association analyses.
## This workflow filters and LD-prunes the variants of each chromosome in parallel, merges the
## pruned chromosomes into one dataset, and runs PCA on the merged data.
##
## ### Workflow Steps:
## 1. **FilterPrune**: For each chromosome, run plink2 to filter variants and perform LD pruning (scattered across chromosomes).
## 2. **MergePgen**: Merge the filtered and pruned PGEN files of all chromosomes into a single dataset.
## 3. **Plink2PCA**: Run plink2 PCA on the merged dataset to calculate the genotype PCs.
## 4. **CopyFile (Optional)**: Copy the PCA file to the GCP folder, only when target_gcp_folder is provided.
##
## ### Inputs:
## - chromosomes: Chromosome names, in the same order as the PGEN, PVAR and PSAM files
## - pgen_files: Per-chromosome PGEN files
## - pvar_files: Per-chromosome PVAR files
## - psam_files: Per-chromosome PSAM files
## - output_prefix: Prefix for output filenames
## - n_geno_pcs: Number of genotype PCs to calculate (default 20)
## - plink2_filter_option: plink2 options for variant filtering (default "--chr 1-22 --maf 0.05 --geno 0.01")
## - indep_pairwise_option: plink2 options for LD pruning (default "--indep-pairwise 50000 200 0.05")
## - target_gcp_folder: Optional Google Cloud Storage folder path for copying results.
##
## ### Outputs:
## - output_pca_file: Genotype PCA file (plink2 eigenvec)
##
## ### Notes:
## - The chromosomes, pgen_files, pvar_files and psam_files arrays must have the same length and order
## - The default filter option keeps autosomes only (--chr 1-22)
## - File copy operation to GCP is optional and only executed if a target folder is provided

import "../../../tasks/vumc_biostatistics/GcpUtils.wdl" as GcpUtils
import "../../../tasks/vumc_biostatistics/Plink2Utils.wdl" as Plink2Utils

workflow VUMCGenotypePCAMultiChromosomes {
  input {
    Array[String] chromosomes

    Array[File] pgen_files
    Array[File] pvar_files
    Array[File] psam_files

    String output_prefix

    Int n_geno_pcs = 20

    String plink2_filter_option="--chr 1-22 --maf 0.05 --geno 0.01"
    String indep_pairwise_option="--indep-pairwise 50000 200 0.05"


    String? target_gcp_folder
  }

  parameter_meta {
    chromosomes: "Chromosome names, in the same order as the PGEN, PVAR and PSAM files"
    pgen_files: "Per-chromosome PGEN files"
    pvar_files: "Per-chromosome PVAR files"
    psam_files: "Per-chromosome PSAM files"
    output_prefix: "Prefix for output filenames"
    n_geno_pcs: "Optional. Number of genotype PCs to calculate. Defaults to 20"
    plink2_filter_option: "Optional. plink2 options for variant filtering. Defaults to '--chr 1-22 --maf 0.05 --geno 0.01'"
    indep_pairwise_option: "Optional. plink2 options for LD pruning. Defaults to '--indep-pairwise 50000 200 0.05'"
    target_gcp_folder: "Optional GCP folder path to copy the PCA file to after completion"
  }

  Int num_chromsome = length(chromosomes)

  scatter(chrom_ind in range(num_chromsome)){
    File pgen_file = pgen_files[chrom_ind]
    File pvar_file = pvar_files[chrom_ind]
    File psam_file = psam_files[chrom_ind]
    String chromosome = chromosomes[chrom_ind]

    call Plink2Utils.PgenFilterAndPrune as FilterPrune {
      input:
        input_pgen = pgen_file,
        input_pvar = pvar_file,
        input_psam = psam_file,
        plink2_filter_option = plink2_filter_option,
        indep_pairwise_option = indep_pairwise_option,
        output_prefix = output_prefix + "." + chromosome + ".filter_prune"
    }
  }

  call Plink2Utils.MergePgenFiles as MergePgen {
    input:
      input_pgen_files = FilterPrune.output_pgen,
      input_pvar_files = FilterPrune.output_pvar,
      input_psam_files = FilterPrune.output_psam,
      output_prefix = output_prefix + ".filter_prune"
  }

  call Plink2Utils.Plink2PCA {
    input:
      pgen_file = MergePgen.output_pgen,
      pvar_file = MergePgen.output_pvar,
      psam_file = MergePgen.output_psam,
      n_geno_pcs = n_geno_pcs,
      output_prefix = output_prefix
  }

  if(defined(target_gcp_folder)){
    call GcpUtils.MoveOrCopyOneFile as CopyFile {
      input:
        source_file = Plink2PCA.output_pca_file,
        is_move_file = false,
        target_gcp_folder = select_first([target_gcp_folder])
    }
  }

  output {
    File output_pca_file = select_first([CopyFile.output_file, Plink2PCA.output_pca_file])
  }
}

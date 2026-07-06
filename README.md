# Project 3: Link analysis
The task is to implement a ranking system based on the PageRank index, processing the arXiv dataset, published under the Public Domain license. The entities to be ranked can be authors (linked together if they co-authored at least one paper), but you can choose different entities and/or different strategies to define links.
Important: the techniques used in order to analyze data have to scale up to larger datasets.
The project is carried out individually. Code is written in Python 3, tools: pyspark, hdfs, dataclasses.
The project is available through a public github repository, containing code and a report describing the work done. 
Code should is implemented using a jupyter notebook executable on Google colab.


## Report
The project report is provided in LaTeX and will be evaluated according to the following criteria:
- correctness of the general methodological approach,
- replicability of the experiments,
- scalability of the proposed solution,
- clarity of exposition.

The report contains the following information:
- the chosen dataset, and the parts of the latter which have been considered,
- how data have been organized,
- the applied pre-processing techniques,
- the considered algorithms and their implementations,
- how the proposed solution scales up with data size,
- a description of the experiments,
- comments and discussion on the experimental results.

## Declaration 
I declare that this material, which I now submit for assessment, is entirely my own work and has not been taken from the work of others, save and to the extent that such work has been cited and acknowledged within the text of my work, and including any code produced using generative AI systems. I understand that plagiarism, collusion, and copying are grave and serious offences in the university and accept the penalties that would be imposed should I engage in plagiarism, collusion or copying. This assignment, or any part of it, has not been previously submitted by me/us or any other person for assessment on this or any other course of study.

Proposed solution is not based on the ones published in Kaggle, or on any other preexisting project.

## Dataset
Projects is based on dataset published on Kaggle. The project should download the selected dataset code execution, authenticating using the Kaggle API (https://github.com/Kaggle/kaggle-api): 
```
curl -L -o "$HOME/Downloads/arxiv.zip" \
https://www.kaggle.com/api/v1/datasets/download/Cornell-University/arxiv
```


## [Reference link](https://docs.google.com/document/d/1yyHz1_6wfmnBTIBLX16KQeg1O17vb-H_DnIFuU-TK0Y/edit?pli=1&tab=t.0#heading=h.pxkpwsogp2fo)   

# Build the paper: pdflatex -> bibtex -> pdflatex x2.
#
# Works from Git Bash (make runs recipes in sh) and from PowerShell/cmd
# (make runs recipes in cmd.exe). latexmk is not used because MiKTeX's
# latexmk needs perl, which is only on PATH inside Git Bash.

DOC   = main
TEX   = pdflatex -interaction=nonstopmode -halt-on-error -file-line-error
BIB   = bibtex
JUNK  = $(DOC).aux $(DOC).bbl $(DOC).blg $(DOC).log $(DOC).out \
        $(DOC).fls $(DOC).fdb_latexmk $(DOC).toc

# Under cmd.exe %COMSPEC% expands to a path; under sh it stays literal.
ifeq ($(shell echo %COMSPEC%),%COMSPEC%)
  RM = rm -f
else
  RM = del /q 2>nul
endif

.PHONY: all pdf clean distclean

all: pdf

pdf: $(DOC).pdf

$(DOC).pdf: $(DOC).tex refs.bib
	$(TEX) $(DOC).tex
	$(BIB) $(DOC)
	$(TEX) $(DOC).tex
	$(TEX) $(DOC).tex

# Remove auxiliary files, keep the PDF.
clean:
	-$(RM) $(JUNK)

# Remove auxiliary files and the PDF.
distclean: clean
	-$(RM) $(DOC).pdf
